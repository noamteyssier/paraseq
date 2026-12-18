# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).


## 0.6.5

### Changed

- Dependencies upgraded to their latest versions (`itertools` 0.16, `fearless_simd` 1.3.0 off its release candidate, patch bumps elsewhere), so builds no longer resolve to yanked releases.

### Removed

- Unused `env_logger` dependency.

## 0.6.4

### Added

- `on_batch_released` on `ParallelProcessor`, `PairedParallelProcessor`, `MultiParallelProcessor` and `GenericProcessor`: called after `on_batch_complete`, once later batches may commit (in ordered mode, after the order gate has moved past the batch). Work deferred from an ordered `on_batch_complete`, such as compressing output, runs here without holding up other threads' batches. Default no-op; forwarded by `Ordered`.

### Fixed

- With a record limit set, a FASTQ cut after the limit no longer fails the limited read: the whole records before the cut are handed on when they meet the limit, as in 0.6.2. A cut before the limit is still an error.

## 0.6.3

### Added

- `set_source_name` / `source_name` on `fasta`, `fastq` and `fastx` readers: name the input (a path, typically) in the format errors its records raise, shown as `<name>: <error>`. Readers built from a path by `ReaderBuilder` are named already. Wrapped errors are `Error::InInput`; `Error::root()` gives the error inside. Unnamed readers report errors as before.
- `Error::TruncatedRecord`, returned when a FASTQ input ends inside a record.

### Fixed

- A FASTQ cut short inside its last record is now an error. Previously a cut one or two lines into the record, or partway through a header, read as complete and the cut record was dropped, and so was a cut inside the quality line when it was caught only on iteration. Trailing whitespace and a final record without its newline are still accepted. The error is raised by the `fill` that reaches the cut, before its records are handed on, so paired inputs read in lockstep report the truncation (naming the file) instead of "Incompatible record set sizes". Truncation is now detected for every input, including pipes, with no extra pass.

### Changed

- A final newline-less FASTQ record cut inside its quality line now fails the `fill` that forms it (as `UnequalLengths`) instead of failing when the record set is iterated.

## 0.6.2

### Fixed

- `ThreadPool`: once `total_live()` has fallen to a shrunk target, no further worker is admitted until a slot is free, so a supervisor that waits for that count before handing the freed CPUs elsewhere can no longer be over-subscribed. Previously a worker checked the target and counted itself live as two separate steps, and admission was by worker index alone: a shrink landing between the two steps, or a not-yet-counted worker under the new target starting beside retirees still finishing their last batch, let up to one batch per such worker run after the shrink had been acknowledged (seen as +1 to +3 workers at startup under CPU contention, and every worker but one when the window is held open). Workers are now admitted under the pool's gate, against both their index and the live count; parking and exiting notify waiting workers. No change on the per-batch path.

## 0.6.0

### Added

- `ReaderBuilder`, a single entry point for constructing `fasta`/`fastq`/`fastx` readers from a path, stdin, url, ssh, or gcs source, with chainable `.batch_size()`, `.record_limit()`, `.ssh_args()`, `.gcloud_args()`, and `.project()` config.
- Windows (`\r\n`) line endings in `fasta` and `fastq`: a `\r` before the terminating `\n` is no longer treated as part of the id, sequence, or quality. Previously it was counted as a base, or caused a spurious sequence/quality length mismatch. No measurable throughput change on FASTQ; ~1% on FASTA. For multi-line FASTA, the line ending is detected from each record's first line, and `seq_raw()` still returns the raw bytes including line endings.

### Changed

- The resizable `ThreadPool`/`PoolParallelReader` API is now always available (no longer gated behind the `pool` feature flag), and is the sole implementation behind every parallel entry point: a fixed thread count is now a `ThreadPool` whose target never moves. Benchmarked against the previous fixed-thread implementation on a 50M-record FASTQ across 1/2/4/8/10 threads with no measurable overhead (within ~1% noise).
- `paraseq::gcs` and `paraseq::ssh` moved to `paraseq::remote::gcs` and `paraseq::remote::ssh`, grouping the remote-transport backends under one module instead of the crate root. Most callers go through `ReaderBuilder` and are unaffected.
- `ProcessError` merged into `Error`, and `paraseq::Result<T>` now aliases `Result<T, Error>`, so the crate has one error type instead of two with a wrapping relationship between them. `IntoProcessError`/`into_process_error` renamed to `IntoParaseqError`/`into_paraseq_error` to match.
- Examples now all construct readers through `ReaderBuilder` and are generic over FASTA/FASTQ via the auto-detecting `fastx` reader (except `htslib`).

### Removed

- `from_url`, `from_ssh`, `from_gcs`, `from_gcs_with_gcloud_args`, and `from_gcs_with_project` on `fasta::Reader`, `fastq::Reader`, and `fastx::Reader` — use `ReaderBuilder::url(..)`/`::ssh(..)`/`::gcs(..)` with `.build_fasta()`/`.build_fastq()`/`.build()` instead. Likewise `from_path`, `from_stdin`, and `from_optional_path` on those readers — use `ReaderBuilder::path(..)`/`::stdin()`/`::optional_path(..)` (`Reader::new` is unchanged). The `htslib::Reader` constructors are unaffected.
- `parking_lot` dependency — all internal `Mutex`/`Condvar` usage now uses `std::sync`. Benchmarking on real FASTQ workloads showed no measurable difference, since these locks aren't contended enough to matter.
- `pool` feature flag — see Changed.
- The `fastx`, `multiline_fasta`, and `reloading` examples, which duplicated `read_write`, `naive`, and `reloading_parallel`.

### Performance

- Record-boundary scanning (`\n` in `fastq`, `>` in `fasta`) now uses an explicit `u8x64` SIMD compare via `fearless_simd` instead of `memchr::memchr_iter`. On real data this measured ~1.5-2x throughput on FASTQ (newlines every ~220bp) and ~8-20% on FASTA (sparse `>`, once per multi-KB record). (tests are measuring in-memory parsing not I/O.)
- `fasta` and `fastq` field accessors strip the trailing `\r`/`\n` without redundant bounds guards, and multiline `fasta` `seq()` copies its final line unconditionally. ~3-5% on in-memory FASTQ and single-line FASTA parsing; no change on multiline FASTA.
- `fastq` newline scanning writes every newline offset in bulk (four unconditional writes per 64-byte chunk, advanced by popcount) and builds record positions from groups of four, replacing the per-newline state machine, with no `unsafe`. ~35% on variable-length reads (59.7 → 38.7 ms for 2M records) and no change on fixed-length reads, where branches already predict well.
- `fasta` `seq()` detects single-line records with one `memchr` (no SIMD dispatch per record) and de-wraps multiline records straight into the output without building an intermediate newline-offset `Vec`. On in-memory parsing: ~42% on single-line fixed-length reads, ~21% single-line variable-length, ~29% and ~12% on short multiline records.
- `fasta` `seq()` de-wraps fixed-width multiline records by stride, checking that each newline sits where expected instead of searching for it, and falls back to the width-agnostic path for irregular layouts (output is identical). ~40% on 80-column wrapped FASTA with variable-length records (49.6 → 30.2 ms for 400MB), ~7% on short 60-column records.

## 0.5.1

### Added

- Experimental `Pool` feature for dynamically allocating threads during a processing run under a feature flag.

## 0.5.0

### Added

- A global record index to the `Record` trait to keep track of original record positions in the input file
- `parallel::Ordered<P>` processor wrapper for opt-in output ordering: serializes `on_batch_complete` calls to match the original record stream order, at the cost of head-of-line blocking on the slowest outstanding batch. `process_record`/`process_record_batch` remain fully parallel.

### Fixed

- Fixed a race between claiming a batch's position in the stream and the reader's internal lock around `fill`, which could let offset/limit range processing (and ordering) attribute the wrong records to a batch under high thread contention with small batch sizes.
- Paired and multi-file processing (`process_parallel_paired`, `process_parallel_multi`, and their `_range` variants) now return an error instead of silently dropping trailing records when the input files have different lengths and the mismatch isn't caught within a single batch.
- Interleaved paired/multi processing (`process_parallel_interleaved`, `process_parallel_multi_interleaved`) now validates that each batch's record count is an exact multiple of the pair/arity size before processing it, instead of silently truncating a trailing partial record.

### Performance

- Paired and multi-file parallel processing no longer serializes every worker thread's reads behind a single lock; each file's decompression can again fully overlap with other files' and other threads' reads, restoring throughput to the same level as single-end processing.

## 0.4.14

### Fixed

- Fixed a bug in handling malformed data (regression test added) ([#69](https://github.com/noamteyssier/paraseq/pull/69))
- `seq_raw` no longer includes the trailing newline for FASTA records ([#68](https://github.com/noamteyssier/paraseq/pull/68))

### Performance

- Use uninitialized memory when filling buffers to reduce zero-initialization overhead ([#68](https://github.com/noamteyssier/paraseq/pull/68))
- Scan for newlines and build positions in a single pass ([#66](https://github.com/noamteyssier/paraseq/pull/66))

### Testing

- Added fuzz testing for FASTA/FASTQ/FASTX parsing ([#69](https://github.com/noamteyssier/paraseq/pull/69))
- Added a `justfile` with test/fuzzing-specific recipes ([#69](https://github.com/noamteyssier/paraseq/pull/69))

### CI

- Added `fmt` and `clippy` checks to CI ([#67](https://github.com/noamteyssier/paraseq/pull/67))
- Refactored CI to run examples in a single runner with a shared compilation step ([#67](https://github.com/noamteyssier/paraseq/pull/67))
- Examples simplified with a common API and added documentation ([#67](https://github.com/noamteyssier/paraseq/pull/67))

## (start - 0.4.13)

No changelog - see github releases or git history before this version
