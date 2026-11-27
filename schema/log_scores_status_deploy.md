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
archiver, so a failed load also stops the archivers after it and the
PostgreSQL cleanup, which only deletes rows that every archiver has stored.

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

The archiver can't add the column itself. Its service accounts
(`beta-logscores@` and `logscores@ntppool.iam.gserviceaccount.com`) have the
custom role `projects/ntppool/roles/bigquery.loader` on their dataset, plus
`roles/bigquery.jobUser`; neither has `bigquery.tables.update`, which a load
with `ALLOW_FIELD_ADDITION` needs. The loader doesn't set that option, so
every new avro field needs this manual step before the release that writes
it.

Check the schema before (no `status` field) and after:

```sh
bq show --schema --format=prettyjson ntppool:ntpbeta.log_scores
bq show --schema --format=prettyjson ntppool:ntppool.log_scores
```

Add the column in `ntpbeta` first. The running archiver's avro has no
`status` field, and its next load (every 10 minutes) puts NULL there. Once
that load has succeeded, do `ntppool`:

```sql
ALTER TABLE `ntppool.ntpbeta.log_scores` ADD COLUMN IF NOT EXISTS status STRING;
ALTER TABLE `ntppool.ntppool.log_scores` ADD COLUMN IF NOT EXISTS status STRING;
```

```sh
bq query --nouse_legacy_sql --project_id=ntppool \
  'ALTER TABLE `ntppool.ntpbeta.log_scores` ADD COLUMN IF NOT EXISTS status STRING'
```

Recent load jobs and their errors (the archiver log has `job load error:`
when one fails, and its entry in `log_scores_archive_status` stops
advancing):

```sh
bq ls -j -a -n 10 --project_id=ntppool
bq show --project_id=ntppool --format=prettyjson -j <job_id> | jq '.status'
```

## Other readers

data-api selects explicit columns (`chdb/logscores.go`), so it ignores the new
column and needs no change.

The `gcsavro` archiver writes the same avro to `gs://logscores` (ntppool) and
`gs://beta-logscores` (ntpbeta), and the file archiver to `avro_path`. No code
in our repositories reads those files back. Checked in BigQuery on
2026-11-27:

- Two Data Transfer configs, `beta-logscores` and `pool-logscores`, load
  `gs://<bucket>/*/*.avro` into `log_scores`. They are from 2019, have no
  schedule and are in state FAILED; they were one-off backfills.
- `ntpbeta.monthly_scores` is a view with `count(*)` by month over
  `log_scores`; a new column doesn't change it.
- No external tables and no scheduled queries.
- Both datasets give READER to `allAuthenticatedUsers`. Only a reader who
  copies `log_scores` with `SELECT *` into a table with a fixed column list
  would notice the new column.

To check again:

```sh
bq ls --transfer_config --transfer_location=us --project_id=ntppool
bq ls -n 1000 --format=prettyjson ntppool:ntpbeta | jq -c '[.[] | select(.type != "TABLE") | {id, type}]'
bq ls -n 1000 --format=prettyjson ntppool:ntppool | jq -c '[.[] | select(.type != "TABLE") | {id, type}]'
```

## Check

Once the archiver has run after the monitor-api rollout, count the rows
written since the rollout finished (rows from before it are NULL too):

```sql
SELECT status, count() FROM <db>.log_scores WHERE ts > '<rollout finished, UTC>' GROUP BY status;
```

Expect `candidate`, `testing` and `active` from monitors (also `paused`
while monitor-api still hands out paused rows, and `reserve` once the monitor
reserve tier exists: the status is the `server_scores` row's at submit time),
NULL from the scorer, and no `''` row. To confirm the NULL rows are all the scorer's, run
the PostgreSQL check, which can join `monitors`:

```sql
SELECT m.type, ls.status, count(*) FROM log_scores ls JOIN monitors m ON m.id = ls.monitor_id
WHERE ls.ts > '<rollout finished>' GROUP BY 1, 2;
```

BigQuery, after its next load:

```sql
SELECT status, COUNT(*) FROM `ntppool.<dataset>.log_scores` WHERE ts > '<rollout finished>' GROUP BY status;
```
