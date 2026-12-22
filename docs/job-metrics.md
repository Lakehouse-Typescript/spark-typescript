# Job metrics

`SparkContext.withJobMetrics` captures job IDs and completed snapshots for RDD actions while preserving each action's existing result value.

```typescript
const captured = await spark.withJobMetrics(() => accounts.count());

console.log(captured.value);
for (const metrics of captured.metrics) {
  console.log(metrics.jobId, metrics.status, metrics.durationMs);
}
```

Use `spark.metrics(jobId)` to read a later snapshot by job ID. The context keeps the 100 most recent snapshots. A snapshot contains the job status, timestamps, duration, stage count, task count, attempts, completed and failed tasks, and retried tasks.

The returned snapshots are read-only. A running job reports its current duration, and completed jobs include their completion time.
