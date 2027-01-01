# Job metrics

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

`SparkContext.withJobMetrics` captures job IDs and completed snapshots for RDD actions while preserving each action's existing result value. The example uses a `SparkContext` named `spark`.

```typescript
const accounts = spark.parallelize(['a', 'b', 'c'], 3);
const captured = await spark.withJobMetrics(() => accounts.count());

console.log(captured.value);
for (const metrics of captured.metrics) {
  console.log(metrics.jobId, metrics.status, metrics.durationMs);
}
```

Use `spark.metrics(jobId)` to read a later snapshot by job ID. The context keeps the 100 most recent snapshots. A snapshot contains the job status, timestamps, duration, stage count, task count, attempts, completed and failed tasks, and retried tasks.

The returned snapshots are read-only. A running job reports its current duration, and completed jobs include their completion time.

## Inspect individual attempts

`recentTaskAttempts` holds the latest 100 finished attempts in completion order.
Each immutable entry identifies the stage, partition, zero-based attempt number,
status and elapsed milliseconds. Concurrent durations can overlap. The job-level
counts include every attempt.

Local keyed combines also populate these counters. A failed attempt reports
work consumed before the error, so filter by status when measuring useful work.

| Field | Meaning |
| --- | --- |
| `combineInputRecords` | Input pairs received by map-side combiners |
| `combineOutputRecords` | Merged pairs yielded to downstream consumers |
| `spillRuns` | Completed map-side combine spills |
| `spillBytesWritten`, `spillBytesRead` | Serialized combine payload bytes written and read by this attempt |
| `peakMapKeys`, `peakReduceKeys` | Largest distinct-key map observed on each side of the combine |

Counters start at zero. Their scope is local keyed combines. Use process memory
measurements alongside peak key counts when comparing different value sizes.
