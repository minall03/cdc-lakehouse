# Interview notes
**One line:** I replay a messy change feed into a history table that is always correct, supports time travel, and recovers from a crash.

- **Why `lsn` and not arrival time?** Arrival order is wrong when events are delayed. The source's commit number is the truth.
- **How does a late old update not overwrite a newer one?** The chain for each key is rebuilt in lsn order, so it lands before the newer row and only closes that row's earlier range.
- **What makes the commit atomic?** Data goes in a new directory; the version exists only when a small commit file is renamed into place. Rename is atomic on a file system.
- **What happens on a crash?** Readers keep the last committed version. The orphan directory is removed by vacuum. Re-running the batch gives the same result.
- **How do you know it is right?** Every test compares with an oracle: a plain replay of the log in commit order.
- **What would change in production?** Use Delta/Iceberg MERGE, rewrite only touched files, partition by date, add an orchestrator and monitoring.
- **Weakness to admit:** the feed is simulated, and full-table rewrites do not scale.
