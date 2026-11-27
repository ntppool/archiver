# Add log_scores.status to ClickHouse and BigQuery

The archiver copies `log_scores.status` (the status the monitor had for the
server when it submitted: `candidate`, `testing`, `active`, ...) to the
`status` column. Rows from the scorer and rows written before the PostgreSQL
column existed have no status and are stored as NULL, never as `''`.

## Order

1. api migration 051 (adds `log_scores.status` in PostgreSQL).
2. The ClickHouse DDL below, in all three databases.
3. The BigQuery column below, in the `ntpbeta` and `ntppool` datasets.
4. The archiver release that writes `status`.
5. monitor-api and monitor-scorer, which need migration 051.

The ClickHouse DDL has to come before the archiver release: the archiver's
INSERT names `status`, and fails if the table has no such column. The
BigQuery column has to come first too: the BigQuery archiver loads the same
avro files, which now have a `status` field, and BigQuery rejects a load with
a field the table doesn't have. The archiver stops at the first failing
archiver, so a failed BigQuery load also stops ClickHouse archiving and the
PostgreSQL cleanup.

The archiver release has to come before monitor-api only so that no row with
a status is archived without it. An archiver without the column in PostgreSQL
(migration 051 not yet run) still works; it checks for the column before
selecting it.

## ClickHouse

Databases, in this order: `askntp`, `ntpbeta`, `ntppool`.

These are Replicated databases, so run each statement once against one node
with no `ON CLUSTER` (`ON CLUSTER` is rejected, and the database engine
propagates the DDL). See `ntppool/log_scores_shard4_deploy.md`.

Alter the shard table first, then the Distributed table. Rows inserted into
`log_scores` with a column the shard table lacks can't be sent to the shard;
with asynchronous Distributed inserts they stay queued and the sends fail
until the shard table has the column.

```sql
ALTER TABLE <db>.log_scores_shard4 ADD COLUMN IF NOT EXISTS status LowCardinality(Nullable(String)) CODEC(ZSTD(3)) AFTER error;
ALTER TABLE <db>.log_scores ADD COLUMN IF NOT EXISTS status LowCardinality(Nullable(String)) CODEC(ZSTD(3)) AFTER error;
```

The `schema/<db>/log_scores_shard4.sql` and `log_scores.sql` files have the
same column, for new installs.

## BigQuery

Project `ntppool`, datasets `ntpbeta` and `ntppool` (askntp has no BigQuery
archiver). New BigQuery columns are NULLABLE.

```sql
ALTER TABLE `ntppool.ntpbeta.log_scores` ADD COLUMN IF NOT EXISTS status STRING;
ALTER TABLE `ntppool.ntppool.log_scores` ADD COLUMN IF NOT EXISTS status STRING;
```

## Other readers

data-api selects explicit columns (`chdb/logscores.go`), so it ignores the new
column and needs no change.

## Check

Once the archiver has run after the monitor-api rollout, count the rows
written since the rollout finished (rows from before it are NULL too):

```sql
SELECT status, count() FROM <db>.log_scores WHERE ts > '<rollout finished, UTC>' GROUP BY status;
```

Expect `candidate`, `testing` and `active` from monitors and NULL from the
scorer, and no `''` row. To confirm the NULL rows are all the scorer's, run
the PostgreSQL check, which can join `monitors`:

```sql
SELECT m.type, ls.status, count(*) FROM log_scores ls JOIN monitors m ON m.id = ls.monitor_id
WHERE ls.ts > '<rollout finished>' GROUP BY 1, 2;
```

BigQuery, after its next load:

```sql
SELECT status, COUNT(*) FROM `ntppool.<dataset>.log_scores` WHERE ts > '<rollout finished>' GROUP BY status;
```
