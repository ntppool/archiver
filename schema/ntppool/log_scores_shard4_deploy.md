# Deploy log_scores_shard4 (storage reduction rewrite)

Covers `askntp`, `ntpbeta` and `ntppool`. Design and benchmarks:
`~/src/go/ntp/monitor/plans/2026-08-01-clickhouse-log-scores-compression.md`.

Per-database runbooks, which supersede this file where they differ:
`docs/log_scores_shard4-askntp.md` (stage 1, done 2026-09-20) and
`docs/log_scores_shard4-ntpbeta.md` (stage 2). Stage 3 is section 6 below.

**Status, 2026-10-20: all three databases are on `log_scores_shard4`.**
ntppool swapped at 04:01 UTC; the old local tables are dropped everywhere, and
archiver `2.0.0` / data-api `0.9.2` are the `ntp-base` tags with no overlay
pins. What ntppool taught is in section 6.6.

**Precondition (Ask, 2026-09-20): a database moves to `log_scores_shard4` only
after it is on PostgreSQL.** `askntp` already was. `ntpbeta` and `ntppool` are
MySQL on `ntpdb` and must migrate first. This closes the MySQL archiver route
entirely -- no `mysql`-branch backport of `10f9c37`, no `v1.3.9`, and no
clickhouse-go v2.30.0 path to prove. Everything about `v1.3.7`/`v1.3.8` in
the 2026-08-01 plan (its sections 12.1.2 and 12.1.4) is dead.

**Sequencing (Ask, 2026-09-20):** move the archiver to PostgreSQL with it
scaled to 0, do the `log_scores_shard4` swap, and only then scale the archiver
back up. `2.0.0` cannot write the old table, so there is no point running it
in between.

Migrate in order: **askntp first** (development), then `ntpbeta`, then
`ntppool`. The topology is identical in all three -- `log_scores`
(Distributed) over `log_scores_shard` (ReplicatedMergeTree) -- so there is no
per-database variation in the steps below beyond the database name.

Three changes matter to the writer (`storage/clickhouse/clickhouse.go`):

- `id` is dropped
- `dt` becomes `ALIAS toDate(ts)` and cannot be inserted into
- `offset` becomes `Nullable(Decimal64(7))`, so values must be **rounded**,
  not truncated (`toDecimal64` truncates toward zero, a systematic bias)

## No `ON CLUSTER` -- these are Replicated databases

`askntp`, `ntpbeta` and `ntppool` all use the Replicated database engine:

```
Replicated('/clickhouse/databases/ntppool', '{shard}', '{replica}')
```

The database engine propagates DDL itself, and `ON CLUSTER` is rejected:

```
Code: 80. DB::Exception: It's not initial query.
ON CLUSTER is not allowed for Replicated database. (INCORRECT_QUERY)
```

So every statement here is run **once, against one node**, with no
`ON CLUSTER` clause. This is also why the `schema/` files in the chgw repo
omit it.

The Distributed engine's first argument stays `'scores'`. That names the
cluster queries are routed across and is unrelated to how DDL replicates.

## Engine clause: explicit ZooKeeper path

The new tables use the same explicit form as the live `log_scores_shard`:

```sql
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
```

Under a Replicated database ClickHouse supplies exactly these values when the
arguments are omitted, so `ReplicatedMergeTree()` would be equivalent. The
explicit form is kept so the new table's engine clause matches the table it
replaces verbatim, which makes a `SHOW CREATE TABLE` diff during the swap
trivial to read.

**Confirm before creating**, since this was taken from a quoted
`SHOW CREATE TABLE` rather than a live query at authoring time:

```sql
SHOW CREATE TABLE ntppool.log_scores_shard;
```

If the live clause differs, match it and update these files.

## 0. Confirm the naming generation

`log_scores_shard4` was verified free in all three databases. `ntpbeta` also
carried an orphaned generation 3 (`log_scores3` -> `log_scores_shard3`) with
**zero parts** -- created and abandoned before any data was written, now
being dropped. `ntppool` and `askntp` were already clean. This confirms
`~/src/go/data-api/ddl-temp/{pool,beta}_scores.sql` describes dead tables and
should not be treated as current schema.

```sql
SHOW TABLES FROM askntp  LIKE 'log%';
SHOW TABLES FROM ntpbeta LIKE 'log%';
SHOW TABLES FROM ntppool LIKE 'log%';
```

The `CREATE TABLE` statements here deliberately omit `IF NOT EXISTS` so a
name collision fails loudly rather than backfilling into the wrong table.

## 1. Create the new local table

```sql
-- from schema/askntp/log_scores_shard4.sql
-- from schema/ntpbeta/log_scores_shard4.sql
-- from schema/ntppool/log_scores_shard4.sql
```

## 2. Backfill, one quarter at a time, oldest first

Run on one replica and let replication carry the parts. Peak extra disk
stays at one quarter, and the process is interruptible.

```sql
INSERT INTO ntppool.log_scores_shard4
SELECT monitor_id, server_id, ts, score, step,
       toDecimal64OrNull(toString(round(offset, 7)), 7),
       rtt, leap, warning, nullIf(error, '')
FROM ntppool.log_scores_shard
WHERE ts >= '<quarter start>' AND ts < '<quarter end>'
SETTINGS insert_deduplicate = 0;
```

`dt` appears in neither the column list nor the SELECT -- it is an ALIAS.
`round()` before the cast is what removes the truncation bias.
`nullIf(error, '')` turns the `''` the old archiver wrote for "no error" into
NULL, which is what the fixed archiver writes.

### `insert_deduplicate = 0` is mandatory, and its absence is silent

ReplicatedMergeTree deduplicates *inserted blocks* by checksum
(`replicated_deduplication_window = 1000`). Dropping `id` removes the only
column that made otherwise-identical rows distinct, so whole blocks can hash
identically and be discarded. On `askntp` this silently lost 835,584 rows:

- the INSERT returned success
- `system.query_log` reported `read_rows = written_rows` at the full count
- only `system.events` (`DuplicatedInsertedBlocks`) and `system.part_log`
  (`NewPart` count exceeding `DownloadPart`) showed the loss

Verify every chunk by counting the destination with
`clusterAllReplicas('scores', ...)` -- never by trusting `written_rows`, and
never with a bare count, because the `clickhouse-scores` service round-robins
between replicas.

`INSERT ... SELECT` is also not atomic: a chunk that fails partway leaves its
rows behind. `TRUNCATE`, or delete that partition, before retrying.

### Chunk size is bounded by memory, not just disk

The server memory cap is 7.2 GiB and is not raisable from a `SETTINGS` clause
(session `max_memory_usage` is already 0/unlimited). Quarters of 1--1.8B rows
should stream fine for a plain copy, but any variant that aggregates -- a
`DISTINCT`, a large `GROUP BY` -- needs monthly chunks. Combined with the disk
headroom problem, monthly INSERTs with quarterly `DROP PARTITION` is the safe
shape for `ntppool`.

### Row duplicates: sweep the whole history before deciding

`askntp` needed a `SELECT DISTINCT` because 34.7% of its rows were exact
duplicates once `id` was dropped. Almost all of it was a single month, 202507,
at 97.1% -- something re-scored and rewrote the same rows ~34 times.

**A single-month spot check is not enough to rule this out.** Sweep the full
history first. `uniq` is approximate (HyperLogLog, sub-1% error) and cheap,
which is all a screen needs; follow up with `uniqExact` only on months that
look wrong:

```sql
SELECT toYYYYMM(ts) AS m, count() AS rows,
       round(100 * (count() - uniq((monitor_id, server_id, ts, score, step,
                                    offset, rtt, leap, warning, error))) / count(), 2) AS dup_pct
FROM ntppool.log_scores_shard
GROUP BY m HAVING rows > 1000 ORDER BY dup_pct DESC LIMIT 15;
```

Results, full history swept 2026-09-20:

| database | typical month | worst month | verdict |
|---|---|---|---|
| `askntp` | 0.1--0.6% | **202507 at 97.1%** | deduplicated, 34.7% of rows dropped |
| `ntpbeta` | under 2% | **202308 at 16.15%** of 68,887,984 rows | **undecided** |
| `ntppool` | under 1.4% | 202304 at 2.41% of 245,498,967 rows | **copy verbatim** |

**`ntppool` needs no deduplication.** All 16.87 billion rows swept (about 20
minutes); the worst month is 2.41% and nothing resembles an incident. Copy it
verbatim and keep the verification as an exact count match.

`ntpbeta`'s 202308 is ~11M duplicate rows -- not the clear-cut junk askntp's
202507 was, but not background noise either. Decide that month on its own
before backfilling `ntpbeta`.

Note on precision: `uniq` is HyperLogLog with roughly 0.5% error, so the
sub-2% figures above are noisy and should not be read as exact. That is fine
for what this screen is for -- finding an order-of-magnitude outlier. Use
`uniqExact` on any month you intend to act on.

Otherwise **do not** carry a blanket `DISTINCT` into a production backfill: at
a fraction of a percent it buys nothing, and a hash table over billions of rows
will not fit in the 7.2 GiB cap. Where a specific month needs it, either
`DISTINCT` that month alone or run
`OPTIMIZE TABLE ... FINAL DEDUPLICATE` on its partition after loading --
duplicates share a `ts`, so they never span partitions.

Verify each quarter before dropping it from the old table. `no_error` must
match; `empty_error` must be 0 on the new table:

```sql
SELECT count(), countIf(offset IS NULL),
       countIf(error IS NULL OR error = '') AS no_error,
       countIf(error = '') AS empty_error
FROM ntppool.log_scores_shard
WHERE ts >= '<quarter start>' AND ts < '<quarter end>';

SELECT count(), countIf(offset IS NULL),
       countIf(error IS NULL OR error = '') AS no_error,
       countIf(error = '') AS empty_error
FROM ntppool.log_scores_shard4
WHERE ts >= '<quarter start>' AND ts < '<quarter end>';

ALTER TABLE ntppool.log_scores_shard DROP PARTITION '<quarter>';
```

## 3. Cut over

Stop the archiver first. **How** differs per environment and getting it wrong
costs a broken release: `askntp` is manual helm, `ntpbeta` and `ntppool` are
Flux-managed and need the HelmRelease suspended first. See the per-database
runbook.

While it is stopped, rows accumulate in the SQL `log_scores` table: the cleanup
archiver only deletes below `MIN(log_score_id)` from
`log_scores_archive_status`, so nothing is lost -- the cost is SQL disk, on
whichever database that environment reads.

`ntppool` writes roughly 15.4M rows/day, about **2 GB/day**, and runs
`retention_days: "1"`, so its `log_scores` table sits at about 24 hours of rows
in steady state and grows past that for the length of the pause. Until the
PostgreSQL migration lands that disk is MySQL on `ntpdb`. **Watch it** for any
pause longer than a few minutes. `ntpbeta` is also `retention_days: "1"` and
far smaller.

Copy the final tail (rows written since the last quarter backfill), then swap
the Distributed table:

```sql
-- from schema/askntp/log_scores.sql
-- from schema/ntpbeta/log_scores.sql
-- from schema/ntppool/log_scores.sql
```

A Distributed table holds no data, so `DROP TABLE` followed by the new
`CREATE` is safe; `EXCHANGE TABLES` also works. Neither takes `ON CLUSTER`.

## 4. Deploy the writer and reader

Only after the swap:

- archiver: stop sending `dt` and `id`, send `offset` as a `decimal.Decimal`
  rounded to 7 places, and send `error` as a nil `*string` when empty so it
  is stored as NULL (`storage/clickhouse/clickhouse.go`). Verified against a
  local server by `scripts/test-clickhouse-integration.sh`.
- data-api: drop `id` from both SELECT lists and `scanLogScore`, and select
  `toFloat64(offset)` (`chdb/logscores.go`)

Then scale the archiver back up. It resumes from
`log_scores_archive_status.log_score_id` and catches up on the backlog.

### NaN / Inf guard is mandatory

A survey of 11.6 billion non-null offsets found **zero** NaN or Inf values,
so this is forward-looking protection rather than a fix for existing data:
PostgreSQL `double precision` can store NaN where MySQL could not, and
`decimal.NewFromFloat` panics on it. The writer must reject or NULL such
values explicitly rather than passing them through.

## 5. Housekeeping

**The `2000-01-01` partition, per database.** Confirm before running anything
-- the two audits disagree and only one of these is known to have rows:

| database | finding | action |
|---|---|---|
| `ntpbeta` | 16 rows, `score -20`, `offset` ~7.46e8, `ts 2000-01-01 21:41:21` | drop from the **source** before backfilling, so it never reaches shard4 |
| `askntp` | none; earliest partition is `202108` | nothing to do |
| `ntppool` | the 2026-08-01 plan saw an **empty** partition (0.00 B, zero rows); the 2026-09-20 audit found none | check, then drop only if it exists |

```sql
SELECT database, partition, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active AND table = 'log_scores_shard' AND partition LIKE '2000%'
GROUP BY database, partition;

ALTER TABLE ntpbeta.log_scores_shard DROP PARTITION '2000-01-01';
```

Either way this is hygiene, **not** a space reclaim, and it does not explain the
`offset` min/max outliers -- those are in live data.

**While you are here, cap the system log tables.** `system.asynchronous_metric_log`
was ~5.6 GiB and had nothing expiring it; it was truncated once and will regrow.
The cluster sits around 90% used, so this is worth doing rather than
rediscovering:

```sql
ALTER TABLE system.asynchronous_metric_log MODIFY TTL event_date + INTERVAL 30 DAY;
```

Drop the old local tables once the new ones have been serving for long
enough to be trusted. Drop the orphaned `ntpbeta.log_scores3` /
`log_scores_shard3` pair at the same time if not already done.

## 6. ntppool (stage 3) -- the delta

Not startable until `ntppool` is on PostgreSQL (see the precondition at the
top). Everything else here is carried from the 2026-08-01 plan, sections 11.3,
12.3.7 and 13.7, which did not survive into the per-database runbooks.

**ntppool is not a bigger ntpbeta.** ntpbeta fits in free space, so it builds
the whole new table, verifies, swaps, and only then drops the old one, keeping
rollback cheap throughout. ntppool cannot: 285 GiB against roughly 35 GiB free
per replica. It **must** drop each source partition as soon as its copy
verifies, which makes the migration irreversible partway through.

### 6.1 Disk -- run the dry run before anything else

`scores` is 1 shard x 2 replicas, so each replica holds the whole dataset and
every step lands on both. Size each step against the **smaller** of the two.

A step costs the **new-format copy of one quarter plus merge room**, not the old
quarter's size. At ~7 bytes/row the copy is about a third of a 2026 quarter (22
bytes/row) and about half of a 2022 one (10 bytes/row). Allow up to twice that
while merges run. Dropping the old quarter then returns all of it.

**The tight moment is the start**, not the end: the 2022--2025 quarters sit at
10--17 bytes/row, so each drop returns less, and at ~10 bytes/row a step can
need more space than the old quarter it replaces.

```sql
-- Read-only. Free space before each quarter's backfill, oldest first, assuming
-- each old quarter is dropped once its copy verifies. Confirm the disk name
-- first: SELECT name, path FROM system.disks;
WITH
    (SELECT min(free_space) FROM clusterAllReplicas('scores', system.disks) WHERE name = 'default') AS free_now,
    7 AS new_bytes_per_row, -- 6.62 measured on 2026 data; replace with the real
                            -- bytes/row after the first quarter lands
    2 AS merge_factor       -- new parts plus one full merge rewrite
SELECT
    partition,
    formatReadableSize(old_bytes) AS old_size,
    formatReadableSize(new_bytes) AS est_new_size,
    formatReadableSize(free_start) AS free_at_start,
    formatReadableSize(new_bytes * merge_factor) AS needed,
    free_start >= new_bytes * merge_factor AS fits
FROM
(
    SELECT partition, old_bytes, new_bytes,
        toInt64(free_now) + sum(toInt64(old_bytes) - toInt64(new_bytes))
            OVER (ORDER BY partition ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS free_start
    FROM
    (
        SELECT partition, sum(bytes_on_disk) AS old_bytes,
               toUInt64(sum(rows) * new_bytes_per_row) AS new_bytes
        FROM system.parts
        WHERE active AND database = 'ntppool' AND table = 'log_scores_shard'
        GROUP BY partition
    )
)
ORDER BY partition
```

**If any row shows `fits = 0`**, cheapest first:

1. **Free space outside `log_scores`.** The system `*_log` tables were 13.4 GiB
   and regrow; detached parts also hold space.
   ```sql
   SELECT table, formatReadableSize(sum(bytes_on_disk)) AS size
   FROM system.parts WHERE active AND database = 'system'
   GROUP BY table ORDER BY sum(bytes_on_disk) DESC LIMIT 10;

   SELECT database, table, count() AS detached_parts
   FROM system.detached_parts GROUP BY database, table;
   ```
2. **Round-trip the tight quarter through S3.** Export it with the fixed
   `export-partitions.sh` (section 7), drop it, then backfill reading `s3(...)`
   instead of the old table. Only one copy is on disk at a time -- but rollback
   for that quarter then depends on the S3 copy.
3. **Resize the volumes.**

### 6.2 Drop limits and timing

- `max_partition_size_to_drop` and `max_table_size_to_drop` are both **50 GB**
  (~46.6 GiB). A bigger drop is refused, and **both can be lifted per query**:
  `ALTER TABLE ntppool.log_scores_shard DROP PARTITION '<quarter>' SETTINGS max_partition_size_to_drop = 0`,
  and the same for `max_table_size_to_drop` on the final `DROP TABLE`. The
  ntpbeta doc's note that ntppool's `DROP TABLE` "will be refused" is true only
  without this override.
- Dropped parts are deleted after `old_parts_lifetime` = **480 s**. Re-check
  `system.disks` about 8 minutes after a drop before starting the next quarter.
- The disk keeps filling meanwhile: ~15.4M rows/day, about 0.3 GiB/day per
  replica at 22 bytes/row.
- **Timing.** Q3 2026 closes 2026-09-30. Starting after that makes Q3 a complete
  quarter Phase 1 can copy and drop, leaving Phase 2 only the October tail.

### 6.3 Point of no return

> The first `ALTER TABLE ntppool.log_scores_shard DROP PARTITION`.

Up to it, rollback is a Distributed repoint plus two redeploys and nothing has
been destroyed. After it, reverting means re-copying from the new table with
disk that by definition will not exist -- dropping partitions is why you are
there. Treat it as a deliberate step, not part of the loop. **Verify the
quarter before dropping it, never after.**

State the tension plainly: ntppool is the one database where disk pressure
forces drop-as-you-go, and the one where rollback matters most. What buys the
confidence back is that askntp and ntpbeta each ran to completion first, so the
schema, the writer and the reader are proven on real data. That, not the disk
arithmetic, is the reason for the staged order -- which is why **ntpbeta must be
complete and verified, not merely started.**

### 6.4 Who notices a dropped partition

Narrow, but not zero. `Logscores()` is `ORDER BY ts DESC LIMIT n`, so even with
an old `since` it reads backwards from the present and stops -- it never reaches
dropped partitions. The exposure is:

- `full_history=true`, which drops both the `ts` predicate and the limit. Gated
  to private/loopback IPs, so internal only.
- Any Grafana dashboard whose time range sits in the past.

data-api connection limits, relevant mainly to that unbounded path:
`max_execution_time` 60 s, `MaxOpenConns` 8, `MaxIdleConns` 3
(`chdb/db.go:84-99`).

### 6.5 Still open for ntppool

All three closed on 2026-10-19/20.

- [x] **Grants were never confirmed.** askntp and ntpbeta are both documented;
      ntppool is not. `data-api/clickhouse-accounts.sql` does not even enumerate
      `archiver_ntppool`. Run it live:
      ```sql
      SHOW GRANTS FOR archiver_ntppool;
      SHOW GRANTS FOR dataapi_ntppool;
      ```
      If any grant is table-scoped rather than `ntppool.*`, `log_scores_shard4`
      needs explicit grants **before** the archiver can write.
      Confirmed database-wide: `INSERT, ALTER TABLE, CREATE TABLE ON
      ntppool.*` for `archiver_ntppool`, `SELECT ON ntppool.*` for
      `dataapi_ntppool`.
- [x] **The image tag.** `ntppool` inherits `archiver` and `data-api` tags from
      `ntp-base/archiver/config-archiver-common.yaml` and
      `ntp-base/data-api/data-api-config.yaml`. ntpbeta pins its own overlay at
      stage 2 precisely so bumping the base does not flip ntppool early. At
      stage 3, bump the base **and remove ntpbeta's temporary override** so both
      converge on one tag. Done in flux-ntp `c140d14` (archiver) and
      `7d1a0b5` (data-api); askntp's archiver and data-api are manual `helm`
      releases, not Flux.
- [x] Record the rollback definition (`SHOW CREATE TABLE ntppool.log_scores`)
      before touching anything.

### 6.6 What ntppool found

ntppool ran 2026-10-19 05:45 UTC to 2026-10-20 04:10 UTC: 29 quarters, 17.6B
rows, 300 GiB old to 84 GiB new (3.4–3.9× from 2023-Q3 on, about 3.3× before).
Copies ran at about 2–3M rows/s; the largest quarter (1.88B rows) took 871 s
plus about 4 minutes to verify. The archiver was paused only for the live
quarter and the swap, 03:44–04:07 UTC. These apply to any future rewrite of
this table:

- **Queries need an explicit `toStartOfWeek(ts)` predicate.** ClickHouse 25.8
  does not derive a range on the key's `toStartOfWeek(ts)` from a predicate on
  `ts`. Without it the primary key falls back to generic exclusion search and
  selects about a quarter's worth of the server's granules (19–37 instead of
  2–6); results are right, reads are 3–10× higher. data-api `0.9.2`
  (`0801d25`) adds `toStartOfWeek(ts) >= toStartOfWeek(toDateTime(?))` (and
  `<=` for ranges); with it, the monitor-filtered queries read 2–3 granules and
  the no-monitor ones 6. Any new reader of `log_scores` needs the same.
- **`OPTIMIZE … FINAL` after copying.** `INSERT … SELECT` writes in the old
  table's `(server_id, ts)` order, so every part spans the whole quarter and
  `ts` min/max prunes nothing. Merging each partition to one part
  (2.1M rows/s per replica, ~54 MiB memory) fixes that, but not the missing
  week predicate above.
- **`WHERE id > N` scans the whole table** (`id` was not in the old sort key;
  one such query read ~300 GiB). Always add a `ts` range.
- **A client disconnect does not cancel a query.** Stopping `kubectl exec`
  left the scan running on the server; check `system.processes` after any
  abort.
- **clickhouse-backup's local backup pins dropped parts.** `create_remote`
  `FREEZE`s every table into hardlinks and keeps them until the upload ends
  (3–5 hours for scores), so a `DROP PARTITION` during it frees nothing. Run
  drops only when `clickhouse-backup list local` is empty.
- **`clickhouse-backup upload --resumable` from the CLI can discard the resume
  state.** It compares its parameters with the ones the watch loop saved
  (`tablePattern "*.*"` vs `""`, `partitions nil` vs `[]`), finds them
  different and wipes `upload.state2` (`cleanupStateIfParamsChange`), then
  starts the whole upload again. A hung `create_remote` was easier to delete
  and let the next scheduled run continue the chain.
- **The swap was not blocked** by Claude Code's auto-mode classifier
  (`CREATE TABLE … log_scores_new` + `EXCHANGE TABLES`); `DROP PARTITION` and
  `DROP TABLE` were, and Ask ran those.

## 7. Tooling that breaks at cut-over

None of this blocks a migration, but each item fails **silently** afterwards,
and `askntp` is already cut over, so some of it is broken today.

- **`k8s/ntpsystem/clickhouse/migrate/export-partitions.sh`** -- guessed the
  local table as `${TABLE}_shard`, falling back to `${TABLE}`. Once the
  Distributed table points at `log_scores_shard4` it finds no parts, prints
  "No partitions found" and **exits 0**, so scheduled exports stop without an
  error. Fixed 2026-09-14 to read the local table from the Distributed engine
  arguments -- **still uncommitted in `k8s`.** The same fix corrected two
  quarterly-partition bugs: a string comparison (`'2026-07-01' < '202609'`) that
  kept the in-progress quarter, and a row filter of
  `toYYYYMM(ts) = ${PARTITION}`, which for a quarterly partition reads
  `toYYYYMM(ts) = 2021` and matches nothing -- an export made with it wrote an
  empty file and "verified" it as 0 = 0.
- **`import-partitions.sh`** -- same `toYYYYMM(ts) = ${PARTITION}` verification
  bug. Not fixed.
- **`ch-migrate`** (Go, same directory) -- selects rows by `_partition_id`, so
  partitions are fine, but `export.go` (`getPartitions`, `queryPartitionMeta`)
  and `verify.go` (`discoverPartitions`) use the same `_shard`-then-bare-name
  lookup. After cut-over `export` logs "no partitions found" and returns
  success.
- **Any S3 Native export taken before a cut-over** carries `dt`, `id` and a
  `Float64` offset, and will not import into `log_scores_shard4`. Re-export
  after each database's cut-over, and do not treat a pre-cut-over export as a
  rollback path.
- **`insert-old.sh` and `reset`** in this repo -- manual scripts with the old
  12-column list. Retire them.

## 8. Known data defects, deliberately not fixed here

Carried from the 2026-08-01 plan section 11.5 so nobody "cleans" them during a
backfill. The migration copies them through unchanged on purpose: rewriting
history would mask the bug instead of fixing it.

- **`rtt` values near `UInt32` max.** 382 rows on ntppool.
  `max(rtt) = 4,294,947,834` is exactly `2^32 - 19,462`, i.e. an RTT of
  **-19.462 ms** reinterpreted as unsigned -- not a 4295-second round trip. The
  wrap is in the writer: `storage/clickhouse/clickhouse.go:93-97` does
  `uint32(*l.RTT)` with no range check, against a `*int64` field and a signed
  SQL `rtt integer` column. The `offset` path got a guard in `2.0.0`; `rtt`
  did not. **Source fixed in monitor `v4.2.0` (`7c18e59`)**: the scorer now
  stores NULL for an RTT that is zero, negative, or over `MaxInt32` µs, logs
  it, and scores the sample as a bad host (`scorer/statusscore/statusscore.go`,
  `rttColumn`). The archiver cast is still unguarded, but it should no longer
  see a negative value once monitor `4.2.0` runs.
- **`rtt = 0` on 3.68% of rows**, alongside 2.54% NULL. The NTP library clamps
  a negative RTT to zero, so zero is the same bad measurement. Monitor `v4.2.0`
  stores NULL for these going forward; existing rows stay as they are.
- **The scorer (`monitor_id = 24`) writes 2--4 byte-identical rows per server
  per second.** ~1,000/day. Irrelevant to storage, but it is the explanation for
  the duplicate-row question each database has to answer before backfilling.
