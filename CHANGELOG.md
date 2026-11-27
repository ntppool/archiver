# Changes

## 2.1.0

### Upgrade notes

- Add the `status` column in ClickHouse and BigQuery before you deploy.
  Without it, ClickHouse inserts and BigQuery loads fail. See
  `schema/log_scores_status_deploy.md`.

### Features

- Archive the status the monitor had for the server (`candidate`,
  `testing`, `active`, ...) with each log score, in ClickHouse, BigQuery
  and the Avro files. Scorer rows and older rows have no status (NULL).

## 2.0.0

### Upgrade notes

- ClickHouse: writes the new `log_scores_shard4` schema and can't write to
  the old `log_scores` table. Deploy together with the cut-over in
  `schema/ntppool/log_scores_shard4_deploy.md`.

## 1.9.0

- Read log scores from PostgreSQL instead of MySQL. The connection comes
  from `DATABASE_URI`, `database.yaml` or the `PG*` environment variables.
