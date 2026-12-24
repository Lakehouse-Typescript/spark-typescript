# Changelog

## 0.2.1 — 2026-12-24

- Use a dense build-side index for hash joins and keep collision lookups correct.

## 0.2.0 — 2026-12-24

- Compare and group tuple and object keys by value.
- Preserve pair operations through filtering, unions, and other pair-preserving transformations.
- Add numeric statistics and histograms.
- Add approximate counts, partitioner tracking, and disk persistence levels.
- Combine remote accumulator updates and renew worker context leases.
- Support HTTPS workers and configurable task deadlines.
- Batch text output and partition probes, and follow input links.
- Require plain values or supported built-ins in shuffles to isolate mutable results.

### Changed

- Evaluate rows through a pull-based engine that avoids a promise per row.
- Run remote tasks on worker threads, so a busy task no longer blocks the
  worker's heartbeats, shuffle reads, and cancellation. `maxConcurrentTasks`
  limits the threads of a worker, and `spark.executor.cores` sets how many tasks
  the driver sends to each executor.
- Write objects as JSON in `saveAsTextFile()` and `pipe()`.
- Keep the tables that a DataFrame was created with when a name is registered again.
- Name the column and the received value when a DataFrame row does not match its schema.
- Warn about `spark.sql.*` settings, which have no effect in the local SQL session.

### Breaking changes

- Divide `range()` like `parallelize()`, and group `coalesce()` partitions like
  Apache Spark. Rows can move to a different partition than before.
- Write checkpoints with row checksums. Checkpoints from earlier builds need to
  be regenerated before they can be read.
- Require plain values or supported built-ins in shuffles to isolate mutable
  results.
- Reject class instances in checkpoints and disk persistence because their
  class cannot be restored from the stored value.
- Return copies of cached rows from actions. Class instances remain shared.

### Added

- Read `.gz`, `.deflate`, and `.zst` text files, and reject other compressed formats.
- Replace a table with `{ replace: true }` or remove it with `dropTable()`.
- Accept broadcasts and accumulators nested inside task captures, and register
  one function several times with different captures.

### Fixed

- Recover from executors that stop, restart, freeze, or lose shuffle output or
  broadcasts, and restore all lost map outputs together.
- Keep long remote tasks connected, and keep the data of a context while its tasks run.
- Recognize built-in classes such as `Date` and `Map` in remote callbacks with `instanceof`.
- Remove the output of failed saves and cancelled shuffles, and keep late task
  attempts from changing a finished save.
- Read all output of a piped command, and accept commands that close their input early.
- Drop a byte order mark at the start of a text file, and end lines only at line
  feeds and carriage returns.
- Finish jobs whose tasks wait for shuffles or cached partitions that other
  waiting tasks started.
- Keep growing combiners near `spark.memory.limit`.
- Let timers run and cancellation work while `filter()` or `flatMap()` drops every row.
- Retry a cached partition when another action's failure interrupted it.
- Stop numeric actions and `takeSample()` when they are cancelled.
- Compute exact `histogram()` bounds and accept infinite edges.

## 0.1.0

- Initial TypeScript RDD runtime with local and remote execution.
