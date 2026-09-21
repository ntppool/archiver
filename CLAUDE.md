# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Development Commands

### Build & Test
- `go build -v -o archiver ./cmd/archiver/` - Build the archiver binary
- `GOOS=linux go build -v -o archiver_linux ./cmd/archiver/` - Build for Linux (see Makefile)
- `go test ./...` - Run all tests
- `go test ./storage/fileavro/` - Run specific package tests
- `gofumpt -w .` - Format code (required before commits)

### Running the Archiver
- `./archiver archive` - Run the archiver (default table: log_scores)
- `./archiver archive -t custom_table` - Archive from a specific table

### Local Development Setup
For local development, the easiest storage backends are:
- **File Avro**: Set `avro_path=/tmp/avro-data` to store Avro files locally
- **Local ClickHouse**: Set `ch_dsn` to your local ClickHouse instance

### Configuration Management
The archiver uses Kong for configuration. Application and storage settings come from environment variables; the PostgreSQL connection does not.

#### PostgreSQL Connection
Handled by `pgdb.OpenPool()` from `go.ntppool.org/common/database/pgdb` (see `db/pool.go`). Precedence, highest first:
1. `DATABASE_URI` environment variable
2. `DATABASE_CONFIG_FILE` environment variable (path to a YAML file)
3. `database.yaml` in the working directory, then `/vault/secrets/database.yaml`
4. Standard `PG*` environment variables (`PGHOST`, `PGUSER`, ...)

`database.yaml` format:
```yaml
postgres:
  host: localhost
  port: 5432
  user: archiver
  pass: secret
  name: ntppool
  sslmode: prefer
```

Pool size is set in code (`MaxConns = 25`, `MinConns = 2`) and only applies when using a config file.

**Application Settings** (optional, with defaults):
- `retention_days=15` - Data retention period in days
- `app_valid_tables=log_scores,log_scores_archive,log_scores_test` - Valid table names

#### Storage Backend Configuration
At least one storage backend must be configured:

**ClickHouse**:
- `ch_dsn` - ClickHouse connection string (e.g., `tcp://10.43.92.221:9000/askntp?debug=false&compress=lz4`)

**BigQuery**:
- `bq_dataset` - BigQuery dataset name
- `GOOGLE_APPLICATION_CREDENTIALS` - Path to service account key file (e.g., `keys/ntpdev-ask.json`)

**Google Cloud Storage (GCS)**:
- `gc_bucket` - GCS bucket name for storing Avro files
- `GOOGLE_APPLICATION_CREDENTIALS` - Path to service account key file

**Local Avro Files**:
- `avro_path` - Local directory path for Avro files (e.g., `/tmp/avro-data`)

#### Other Configuration
- `retention_days` - Number of days to retain data (default: 15)

### Development Environment
- Environment files: `ntppool.*.env` (various environments: beta, prod, local)
- Service keys: Stored in `keys/` directory for different environments

## Architecture

### Core Components
- **Main Application**: `cmd/archiver/` - CLI tool using Kong
- **Storage Interface**: `storage/storage.go` - Defines `Archiver` interface with `Store()`, `BatchSizeMinMaxTime()`, `Close()` methods
- **Storage Backends**: Multiple implementations in `storage/` subdirectories
- **Data Models**: `logscore` package for log score data structures

### Storage Backends
The archiver supports multiple storage backends through a pluggable architecture:
- **BigQuery**: `storage/bigquery/` - Google BigQuery integration
- **ClickHouse**: `storage/clickhouse/` - ClickHouse database
- **File Avro**: `storage/fileavro/` - Local Avro files
- **GCS Avro**: `storage/gcsavro/` - Avro files in Google Cloud Storage
- **Cleanup**: `storage/cleanup/` - Data cleanup operations

Backend selection is handled by `SetupArchiver()` function in `archiver.go`.

### Key Dependencies
- `github.com/alecthomas/kong` - CLI framework and configuration management
- `cloud.google.com/go/bigquery` - BigQuery client
- `github.com/ClickHouse/clickhouse-go/v2` - ClickHouse driver
- `github.com/linkedin/goavro/v2` - Avro serialization
- `go.ntppool.org/common` - NTP Pool common utilities

### Database Integration
- Uses `go.ntppool.org/archiver/db` for database connections: `pgxpool` via `pgdb`, with `scany/pgxscan` for struct scanning
- Queries use `$1, $2` placeholders
- Only one archiver runs per table: `pg_try_advisory_lock(hashtext(name))` in `cmd/archiver/main.go`
- PostgreSQL schema: `schema.sql` in the monitor repo (`~/src/go/ntp/monitor/schema.sql`)
- ClickHouse `log_scores_shard4` schema: `schema/` and `docs/log_scores_shard4-*.md`
- MySQL to PostgreSQL migration notes: `docs/postgres-migration.md`

## Configuration
- **Kong-based Configuration**: Centralized configuration management with validation
- **Environment Variables**: Application and storage settings; the database connection comes from `database.yaml` (see above)
- **Built-in Validation**: Fail-fast startup with clear error messages for missing/invalid config
- **Storage Backend Detection**: Automatically detects and validates available storage backends
- **Multi-environment setup**: Different `.env` files for various environments
- **Service account keys**: Stored in `keys/` directory

## Deployment
- Linux builds via `make linux`
- Kubernetes deployment
- Docker image: `harbor.ntppool.org/ntppool/archiver` (tags have no `v` prefix, e.g. `2.0.0`)
- Woodpecker CI (`.woodpecker.yaml`) builds and pushes the image