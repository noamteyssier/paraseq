use itertools::Itertools;

use crate::parallel::ordered::OrderGate;
use crate::parallel::processor::GenericProcessor;
use crate::parallel::single::{process_sequential_generic_range, MTGenericReader};
use crate::{Error, Result};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

/// The implementation behind every parallel entry point. A fixed thread
/// count (see [`crate::parallel::single::process_parallel_generic_range`])
/// is just a [`crate::parallel::ThreadPool`] whose target never moves.
pub(crate) fn process_parallel_pool_range<S: MTGenericReader, T>(
    mut reader: S,
    processor: &mut T,
    pool: &crate::parallel::ThreadPool,
    offset: usize,
    limit: Option<usize>,
) -> Result<()>
where
    T: for<'a> GenericProcessor<S::RefRecord<'a>>,
{
    let mut num_threads = pool.share_target();
    if num_threads == 0 {
        num_threads = num_cpus::get();
    }
    // Only when the pool can never grow. A pool that *starts* at one worker but
    // may be resized has to take the parallel path anyway, or it could never
    // honour a later `set_threads` -- there is no pool in the sequential path.
    if num_threads == 1 && pool.share_max() == 1 {
        return process_sequential_generic_range(reader, processor, offset, limit);
    }

    reader.set_num_threads(num_threads).map_err(Into::into)?;

    let records_processed = Arc::new(AtomicUsize::default());
    let order_gate = Arc::new(OrderGate::new());
    let ordered = processor.requires_ordering();

    let first_error: Mutex<Option<Error>> = Mutex::new(None);
    // Set at end of input (or when the record limit is reached). Parked
    // workers wait on the pool's gate with this in their predicate, so setting
    // it must be paired with `pool.wake_all()` or they would sleep forever.
    let finished = AtomicBool::new(false);

    thread::scope(|scope| -> Result<()> {
        let reader = &reader;
        let ctx = WorkerCtx {
            reader,
            pool,
            first_error: &first_error,
            finished: &finished,
            order_gate: &order_gate,
            ordered,
            offset,
            limit,
        };

        // The whole spawn set, once, each worker with a stable index. A worker
        // whose index is at or above the target parks immediately (allocating
        // nothing); growth wakes it. Because nothing ever spawns after this
        // loop, the worker count is bounded by construction -- there is no
        // claim/release accounting to race against EOF.
        for worker_id in 0..pool.share_max() {
            spawn_worker(
                scope,
                &ctx,
                worker_id,
                processor.clone(),
                records_processed.clone(),
            );
        }
        Ok(())
    })?;

    match first_error.into_inner().unwrap_or(None) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Everything a worker needs that is identical for every worker.
///
/// Grouped so that spawning one takes three arguments rather than a dozen, and
/// so a worker can hand the same context to a successor.
struct WorkerCtx<'env, S> {
    reader: &'env S,
    pool: &'env crate::parallel::ThreadPool,
    first_error: &'env Mutex<Option<Error>>,
    finished: &'env AtomicBool,
    order_gate: &'env Arc<OrderGate>,
    ordered: bool,
    offset: usize,
    limit: Option<usize>,
}

impl<S> Clone for WorkerCtx<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S> Copy for WorkerCtx<'_, S> {}

/// Run one worker of the fixed spawn set.
///
/// The worker parks when its index is at or above the target and resumes when
/// growth brings the target back over it. It allocates its `RecordSet` lazily,
/// on first activation, so a worker that never runs holds no batch memory.
/// Parking happens only at a batch boundary, after the order gate has been
/// advanced past the batch in hand, so ordered mode never waits on a turn a
/// parked worker owes.
fn spawn_worker<'scope, 'env, S, T>(
    scope: &'scope thread::Scope<'scope, 'env>,
    ctx: &WorkerCtx<'env, S>,
    worker_id: usize,
    mut worker_processor: T,
    records_processed: Arc<AtomicUsize>,
) where
    S: MTGenericReader + Sync + 'env,
    T: for<'a> GenericProcessor<S::RefRecord<'a>> + Send + 'env,
{
    let ctx = *ctx;
    scope.spawn(move || {
        let mut record_set: Option<S::RecordSet> = None;
        let mut active = false;

        // As in the fixed path: run the body in a closure so any error can
        // poison the order gate before propagating, rather than deadlocking
        // workers waiting on a batch that will never complete.
        let result: Result<()> = (|| {
            worker_processor.set_thread_id(worker_id);

            loop {
                if ctx.finished.load(Ordering::Acquire) {
                    break;
                }
                // Over target: park until growth or end of input. The
                // predicate is re-checked under the pool's gate, and both
                // `set_threads` and the finished path notify under that same
                // gate, so the wakeup cannot be lost.
                if worker_id >= ctx.pool.share_target() {
                    if active {
                        ctx.pool.exit_live();
                        active = false;
                    }
                    // Parked memory is proportional to *active* workers: the
                    // batch in this set was fully processed and the order gate
                    // advanced past it before we got here, so its contents are
                    // dead -- drop the buffers rather than hold megabytes idle
                    // for however long the pool stays shrunk. Re-activation
                    // re-allocates; resizes happen on controller cadences
                    // (hundreds of ms), so the churn is noise.
                    record_set = None;
                    ctx.pool.park_until(|| {
                        worker_id < ctx.pool.share_target() || ctx.finished.load(Ordering::Acquire)
                    });
                    continue;
                }
                if !active {
                    // Re-checks the target and counts this worker in one step
                    // under the pool's gate, waiting while retirees from a
                    // shrink still hold the slots. If a shrink landed since the
                    // check above (or the run ended), go back round and park
                    // or exit instead of running a batch the caller believes
                    // has already been given up.
                    if !ctx
                        .pool
                        .claim_live(worker_id, || ctx.finished.load(Ordering::Acquire))
                    {
                        continue;
                    }
                    active = true;
                }
                let record_set = record_set.get_or_insert_with(|| ctx.reader.new_record_set());

                if let Some(lim) = ctx.limit {
                    if records_processed.load(Ordering::Relaxed) >= lim {
                        ctx.finished.store(true, Ordering::Release);
                        ctx.pool.wake_all();
                        break;
                    }
                }

                let Some((batch_start, batch_end)) =
                    ctx.reader.fill(record_set).map_err(Into::into)?
                else {
                    ctx.finished.store(true, Ordering::Release);
                    ctx.pool.wake_all();
                    break; // EOF
                };
                let batch_size = batch_end - batch_start;
                let range_end = ctx.limit.map(|lim| ctx.offset + lim).unwrap_or(usize::MAX);

                if batch_end <= ctx.offset {
                    if ctx.ordered {
                        ctx.order_gate.advance(batch_end);
                    }
                    continue;
                }
                if batch_start >= range_end {
                    ctx.finished.store(true, Ordering::Release);
                    ctx.pool.wake_all();
                    break;
                }

                let skip_in_batch = ctx.offset.saturating_sub(batch_start);
                let take_count =
                    (batch_size - skip_in_batch).min(range_end - batch_start - skip_in_batch);

                let records = S::iter(record_set)
                    .skip(skip_in_batch)
                    .take(take_count)
                    .map(|r| r.map_err(Into::into));

                records
                    .process_results(|records| worker_processor.process_record_batch(records))??;

                records_processed.fetch_add(take_count, Ordering::Relaxed);

                if ctx.ordered {
                    ctx.order_gate.wait_turn(batch_start);
                }
                worker_processor.on_batch_complete()?;
                if ctx.ordered {
                    ctx.order_gate.advance(batch_end);
                }
                worker_processor.on_batch_released()?;
            }
            worker_processor.on_thread_complete()?;
            Ok(())
        })();

        if active {
            ctx.pool.exit_live();
        }
        if let Err(e) = result {
            if ctx.ordered {
                ctx.order_gate.poison();
            }
            // An erroring worker also ends the run for its peers -- parked
            // workers in particular, who would otherwise sleep until a wakeup
            // that is never coming once their siblings have stopped filling.
            ctx.finished.store(true, Ordering::Release);
            ctx.pool.wake_all();
            let mut slot = ctx.first_error.lock().unwrap();
            if slot.is_none() {
                *slot = Some(e);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::fastq;
    use crate::parallel::{ParallelProcessor, PoolParallelReader, ThreadPool};
    use crate::Error;
    use crate::Record;

    fn make_fastq(n: usize) -> Vec<u8> {
        (0..n)
            .flat_map(|i| format!("@seq{i}\nACGT\n+\nIIII\n").into_bytes())
            .collect()
    }

    /// Deliberately keeps per-thread state and only publishes it in
    /// `on_thread_complete`, exactly as a real processor does. That is what
    /// makes it sensitive to *where* a new worker's clone comes from.
    #[derive(Clone, Default)]
    struct TallyProcessor {
        total: Arc<AtomicUsize>,
        threads_completed: Arc<AtomicUsize>,
        local: usize,
    }

    impl<Rf: Record> ParallelProcessor<Rf> for TallyProcessor {
        fn process_record(&mut self, _record: Rf) -> Result<(), Error> {
            self.local += 1;
            Ok(())
        }
        fn on_thread_complete(&mut self) -> Result<(), Error> {
            self.total.fetch_add(self.local, Ordering::Relaxed);
            self.threads_completed.fetch_add(1, Ordering::Relaxed);
            self.local = 0;
            Ok(())
        }
    }

    /// A pool that never resizes must behave exactly like a fixed count.
    #[test]
    fn a_fixed_pool_matches_a_fixed_thread_count() {
        const N: usize = 5_000;
        for threads in [1usize, 2, 8] {
            let mut proc = TallyProcessor::default();
            let reader = fastq::Reader::new(Cursor::new(make_fastq(N)));
            reader
                .process_parallel_pool(&mut proc, &ThreadPool::new(threads))
                .unwrap();
            assert_eq!(proc.total.load(Ordering::Relaxed), N, "threads {threads}");
        }
    }

    /// Regression: a worker leaving at EOF used to drop `live` below
    /// `target`, every remaining worker read that as "the pool is short" and
    /// spawned a replacement, which hit EOF and did the same — 3.1 million
    /// workers for a 32-thread run over an 8 M record file. Even with an EOF
    /// guard, a small input could race 9 concurrent workers into an 8-worker
    /// pool, because peers made spawn decisions from observed live counts.
    ///
    /// The fixed spawn set makes the bound structural: workers are spawned
    /// once with stable indices and nothing spawns afterwards, so there is no
    /// decision left to race on. The input here is deliberately tiny (the size
    /// at which the old design failed deterministically), the run is repeated,
    /// and *concurrency* is measured directly rather than inferred from
    /// completion counts.
    #[test]
    fn worker_concurrency_is_bounded_by_construction() {
        const N: usize = 200;
        #[derive(Clone, Default)]
        struct ConcurrencyProbe {
            current: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
            total: Arc<AtomicUsize>,
        }
        impl<Rf: crate::Record> crate::parallel::ParallelProcessor<Rf> for ConcurrencyProbe {
            fn process_record(&mut self, _r: Rf) -> Result<(), Error> {
                let now = self.current.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak.fetch_max(now, Ordering::AcqRel);
                self.total.fetch_add(1, Ordering::Relaxed);
                self.current.fetch_sub(1, Ordering::AcqRel);
                Ok(())
            }
        }

        for _ in 0..25 {
            let proc_template = ConcurrencyProbe::default();
            let mut proc = proc_template.clone();
            let reader = fastq::Reader::new(Cursor::new(make_fastq(N)));
            reader
                .process_parallel_pool(&mut proc, &ThreadPool::new(8))
                .unwrap();
            assert_eq!(proc_template.total.load(Ordering::Relaxed), N);
            let peak = proc_template.peak.load(Ordering::Relaxed);
            assert!(
                peak <= 8,
                "{peak} concurrent workers in an 8-worker pool: the spawn-set \
                 bound has been broken"
            );
        }
    }

    /// Regression: new workers must be cloned from the caller's pristine
    /// processor, never from a running one.
    ///
    /// `Clone` on a processor means "give me a fresh worker". Cloning a worker
    /// mid-flight copies its accumulated `local`, and both copies then publish
    /// it in `on_thread_complete` -- turning 8 M records into 791 billion.
    #[test]
    fn grown_workers_start_from_a_pristine_processor() {
        const N: usize = 200_000;
        let pool = ThreadPool::with_max(1, 8);
        let mut proc = TallyProcessor::default();

        let p2 = pool.clone();
        let grower = std::thread::spawn(move || {
            for n in 2..=8 {
                std::thread::sleep(std::time::Duration::from_micros(200));
                p2.set_threads(n);
            }
        });

        let reader = fastq::Reader::new(Cursor::new(make_fastq(N)));
        reader.process_parallel_pool(&mut proc, &pool).unwrap();
        grower.join().unwrap();

        assert_eq!(
            proc.total.load(Ordering::Relaxed),
            N,
            "records were counted more than once: a growing worker inherited \
             another worker's partial tally"
        );
    }

    /// Growth has to be reachable from a single worker, which means the
    /// `num_threads == 1` sequential short-circuit must look at whether the
    /// pool *can* grow, not at where it starts.
    #[test]
    fn a_pool_starting_at_one_can_still_grow() {
        const N: usize = 200_000;
        let pool = ThreadPool::with_max(1, 4);
        let mut proc = TallyProcessor::default();

        let p2 = pool.clone();
        let grower = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_micros(500));
            p2.set_threads(4);
        });

        let reader = fastq::Reader::new(Cursor::new(make_fastq(N)));
        reader.process_parallel_pool(&mut proc, &pool).unwrap();
        grower.join().unwrap();

        assert_eq!(proc.total.load(Ordering::Relaxed), N);
    }

    /// Shrinking must never retire the last worker.
    ///
    /// The assertion is that this test *finishes*. If the pool could empty
    /// itself there would be no worker left to reach EOF, `thread::scope` would
    /// wait on threads that no longer exist to be created, and the test would
    /// hang rather than fail. Sampling `live()` instead would race the end of
    /// the run, where zero is the correct answer.
    #[test]
    fn shrinking_always_leaves_one_worker() {
        const N: usize = 400_000;
        let pool = ThreadPool::with_max(8, 8);
        let mut proc = TallyProcessor::default();

        let p2 = pool.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s2 = stop.clone();
        let shrinker = std::thread::spawn(move || {
            for n in (1..=8).rev() {
                if s2.load(Ordering::Relaxed) {
                    break;
                }
                p2.set_threads(n);
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
        });

        let reader = fastq::Reader::new(Cursor::new(make_fastq(N)));
        reader.process_parallel_pool(&mut proc, &pool).unwrap();
        stop.store(true, Ordering::Relaxed);
        shrinker.join().unwrap();

        assert_eq!(proc.total.load(Ordering::Relaxed), N);
    }

    /// The property that has to hold under arbitrary resizing: every record is
    /// processed exactly once, however many workers come and go.
    #[test]
    fn thread_churn_processes_every_record_exactly_once() {
        const N: usize = 200_000;
        let pool = ThreadPool::with_max(4, 16);
        let mut proc = TallyProcessor::default();

        let p2 = pool.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s2 = stop.clone();
        let churner = std::thread::spawn(move || {
            let mut n = 1;
            while !s2.load(Ordering::Relaxed) {
                n = if n >= 16 { 1 } else { n + 3 };
                p2.set_threads(n);
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
        });

        let reader = fastq::Reader::new(Cursor::new(make_fastq(N)));
        reader.process_parallel_pool(&mut proc, &pool).unwrap();
        stop.store(true, Ordering::Relaxed);
        churner.join().unwrap();

        assert_eq!(proc.total.load(Ordering::Relaxed), N);
    }

    /// Shrink as soon as the first worker is live -- i.e. while the others are
    /// between deciding to run and being counted -- wait for `total_live` to
    /// acknowledge it, as a supervisor reallocating the freed CPUs would, and
    /// return the peak number of batches in flight from then on.
    fn batches_in_flight_after_acknowledged_shrink(exempt: Option<usize>) -> usize {
        use std::sync::atomic::AtomicBool;
        use std::time::{Duration, Instant};

        #[derive(Clone, Default)]
        struct InFlight {
            now: Arc<AtomicUsize>,
            /// Peak concurrent batches observed *after* the shrink completed.
            peak_after: Arc<AtomicUsize>,
            shrunk: Arc<AtomicBool>,
            total: Arc<AtomicUsize>,
        }
        impl<Rf: Record> ParallelProcessor<Rf> for InFlight {
            fn process_record_batch(
                &mut self,
                records: impl Iterator<Item = Rf>,
            ) -> Result<(), Error> {
                let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
                if self.shrunk.load(Ordering::SeqCst) {
                    self.peak_after.fetch_max(now, Ordering::SeqCst);
                }
                self.total.fetch_add(records.count(), Ordering::Relaxed);
                // Longer than the activation delay, so an early worker is
                // still mid-batch when the delayed ones arrive.
                std::thread::sleep(Duration::from_millis(5));
                self.now.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        }

        const N: usize = 800;
        let pool = ThreadPool::with_max(8, 8);
        pool.set_activation_delay(Duration::from_millis(2), exempt);
        let mut proc = InFlight::default();

        let supervisor = {
            let pool = pool.clone();
            let probe = proc.clone();
            std::thread::spawn(move || {
                while pool.total_live() == 0 {
                    std::thread::yield_now();
                }
                pool.set_threads(1);
                let deadline = Instant::now() + Duration::from_secs(5);
                while pool.total_live() > 1 {
                    assert!(Instant::now() < deadline, "shrink never completed");
                    std::thread::yield_now();
                }
                // The CPUs would be handed away here. Batches already in hand
                // are counted in `total_live`, so from now on at most one
                // batch may be in flight.
                probe.shrunk.store(true, Ordering::SeqCst);
                let busy = probe.now.load(Ordering::SeqCst);
                probe.peak_after.fetch_max(busy, Ordering::SeqCst);
            })
        };

        let reader = fastq::Reader::with_batch_size(Cursor::new(make_fastq(N)), 16).unwrap();
        reader.process_parallel_pool(&mut proc, &pool).unwrap();
        supervisor.join().unwrap();

        assert_eq!(proc.total.load(Ordering::Relaxed), N);
        proc.peak_after.load(Ordering::SeqCst)
    }

    /// Regression: activation checked the target and counted the worker live
    /// as two steps. A shrink landing between them saw `total_live` already at
    /// the new target; every worker caught in that window then counted itself
    /// and ran a batch over budget (7 extra here, ~1 in 10 runs unforced).
    #[test]
    fn a_shrink_between_check_and_count_admits_no_one() {
        let peak = batches_in_flight_after_acknowledged_shrink(None);
        assert!(
            peak <= 1,
            "{peak} batches in flight after a shrink to 1 was acknowledged"
        );
    }

    /// Regression: admission by index alone. Worker 7 is counted first, the
    /// shrink to 1 sees `total_live == 1` and completes -- but that one is a
    /// retiree finishing its batch, and worker 0, entitled by index, was not
    /// counted yet. It must wait for the retiree's slot rather than run beside
    /// it.
    #[test]
    fn an_entitled_worker_waits_for_retirees_to_free_their_slots() {
        let peak = batches_in_flight_after_acknowledged_shrink(Some(7));
        assert!(
            peak <= 1,
            "{peak} batches in flight after a shrink to 1 was acknowledged"
        );
    }

    /// A supervisor outside the run needs the aggregate live count.
    ///
    /// `live()` reports one share, and the pool a caller holds is the *parent*,
    /// whose own share never runs anything once a `Collection` splits it — so the
    /// obvious reading is zero for the whole run. An external scheduler normalising
    /// work against "threads running" then divides by nothing and concludes the
    /// consumer is never busy.
    #[test]
    fn total_live_counts_workers_across_every_share() {
        use crate::fastx::{Collection, CollectionType};

        const N: usize = 200_000;
        let pool = ThreadPool::with_max(8, 8);
        let observer = pool.clone();
        let seen = Arc::new(AtomicUsize::new(0));
        let s2 = Arc::clone(&seen);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let st2 = Arc::clone(&stop);
        let watcher = std::thread::spawn(move || {
            while !st2.load(Ordering::Relaxed) {
                s2.fetch_max(observer.total_live(), Ordering::Relaxed);
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
        });

        let mut proc = TallyProcessor::default();
        let inner: Vec<_> = (0..4)
            .map(|_| crate::fastx::Reader::new(Cursor::new(make_fastq(N))).unwrap())
            .collect();
        Collection::new(inner, CollectionType::Single)
            .unwrap()
            .process_parallel_pool(&mut proc, &pool, None)
            .unwrap();
        stop.store(true, Ordering::Relaxed);
        watcher.join().unwrap();

        assert_eq!(proc.total.load(Ordering::Relaxed), N * 4);
        assert!(
            seen.load(Ordering::Relaxed) > 1,
            "peak total_live was {}, so shares are invisible to the parent",
            seen.load(Ordering::Relaxed)
        );
        // And it unwinds: nothing is left counted after the run.
        assert_eq!(pool.total_live(), 0, "live count leaked after the run");
    }

    /// A `Collection` splits its pool across the readers running at once.
    ///
    /// The regression this guards: handing every reader the *same* pool lets
    /// the first claim every slot, so the rest spawn nothing. Since only a
    /// running worker spawns another, those readers never start and their input
    /// is silently skipped -- the counts come back short, with no error.
    #[test]
    fn a_collection_processes_every_reader_from_a_shared_pool() {
        use crate::fastx::{Collection, CollectionType};

        const N: usize = 5_000;
        for readers in [1usize, 2, 4, 8] {
            let mut proc = TallyProcessor::default();
            let inner: Vec<_> = (0..readers)
                .map(|_| crate::fastx::Reader::new(Cursor::new(make_fastq(N))).unwrap())
                .collect();
            let collection = Collection::new(inner, CollectionType::Single).unwrap();
            // Fewer threads than readers, so the split rounds down toward zero
            // and every share has to be floored at one.
            collection
                .process_parallel_pool(&mut proc, &ThreadPool::new(2), None)
                .unwrap();
            assert_eq!(
                proc.total.load(Ordering::Relaxed),
                N * readers,
                "{readers} readers: some reader was never started"
            );
        }
    }

    /// The same, for the grouped (paired) dispatch path.
    #[test]
    fn a_paired_collection_processes_every_group() {
        use crate::fastx::{Collection, CollectionType};

        const N: usize = 4_000;
        #[derive(Clone, Default)]
        struct PairTally {
            total: Arc<AtomicUsize>,
            local: usize,
        }
        impl<Rf: Record> crate::parallel::PairedParallelProcessor<Rf> for PairTally {
            fn process_record_pair(&mut self, _r1: Rf, _r2: Rf) -> Result<(), Error> {
                self.local += 1;
                Ok(())
            }
            fn on_thread_complete(&mut self) -> Result<(), Error> {
                self.total.fetch_add(self.local, Ordering::Relaxed);
                self.local = 0;
                Ok(())
            }
        }

        for pairs in [1usize, 2, 4] {
            let mut proc = PairTally::default();
            let inner: Vec<_> = (0..pairs * 2)
                .map(|_| crate::fastx::Reader::new(Cursor::new(make_fastq(N))).unwrap())
                .collect();
            let collection = Collection::new(inner, CollectionType::Paired).unwrap();
            collection
                .process_parallel_paired_pool(&mut proc, &ThreadPool::new(2), None)
                .unwrap();
            assert_eq!(
                proc.total.load(Ordering::Relaxed),
                N * pairs,
                "{pairs} pairs: some group was never started"
            );
        }
    }

    /// A share reads the same target as its parent, so one `set_threads`
    /// retargets every reader at once.
    #[test]
    fn shares_track_the_parent_target() {
        let pool = ThreadPool::with_max(16, 32);
        let a = pool.share(4);
        let b = pool.share(4);
        assert_eq!(a.share_target(), 4);
        assert_eq!(b.share_target(), 4);

        pool.set_threads(32);
        assert_eq!(a.share_target(), 8, "a share must see the parent resize");
        assert_eq!(b.share_target(), 8);

        // A share never rounds down to zero workers.
        let thin = pool.share(64);
        assert_eq!(thin.share_target(), 1);
        assert_eq!(thin.share_max(), 1);

        // Live counts are per share, not shared.
        a.enter_live();
        assert_eq!(a.live(), 1);
        assert_eq!(b.live(), 0);
        assert_eq!(pool.total_live(), 1, "the parent sees the aggregate");
        a.exit_live();
    }

    /// A pool never exceeds the ceiling it was built with.
    #[test]
    fn the_maximum_is_respected() {
        let pool = ThreadPool::with_max(2, 4);
        pool.set_threads(999);
        assert_eq!(pool.threads(), 4);
        pool.set_threads(0);
        assert_eq!(
            pool.threads(),
            1,
            "a pool must always want at least one worker"
        );
    }
}
