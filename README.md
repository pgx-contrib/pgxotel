# pgxotel

[![CI](https://github.com/pgx-contrib/pgxotel/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxotel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxotel?include_prereleases)](https://github.com/pgx-contrib/pgxotel/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxotel.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxotel)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxotel)](LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![pgx](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-enabled-blueviolet)](https://opentelemetry.io)

OpenTelemetry tracing and metrics for [pgx v5](https://github.com/jackc/pgx).
Attach `QueryTracer` to any `pgx.ConnConfig` or `pgxpool.Config` to emit both
traces and query duration metrics, and call `RegisterPool` on a `*pgxpool.Pool`
to export connection pool metrics.

## Features

- Instruments all five pgx tracer interfaces: `QueryTracer`, `BatchTracer`,
  `ConnectTracer`, `PrepareTracer`, and `CopyFromTracer`
- Records `db.client.operation.duration` histograms on `Query`, `CopyFrom`, and
  `Batch` directly from `QueryTracer` (respecting filters and ignored errors)
- Exports standard OTel (`db.client.connection.*`) and extended `pgxpool.Stat`
  (`pgx.pool.*`) connection pool metrics via `RegisterPool`
- Low-cardinality span and operation names: extracts an explicit `-- name: Foo`
  comment or falls back to the first SQL keyword (`SELECT`, `INSERT`, …)
- Follows stable OpenTelemetry semantic conventions (`semconv/v1.40.0`):
  `db.system.name`, `db.namespace`, `db.operation.name`, `db.query.text`,
  `db.query.parameter.<n>`, `db.collection.name`, `db.response.status_code`,
  `error.type` (metrics only), `server.address`, `server.port`
- Sensitive attributes (`db.query.text`, `db.query.parameter.<n>`,
  `db.postgresql.pid`) are **opt-in** and disabled by default
- Dynamic global `TracerProvider` and `MeterProvider` resolution when unset
- Composable event and SQL filters (`Accept*`, `Ignore*`) that suppress both
  spans and query metrics cleanly

## Installation

```bash
go get github.com/pgx-contrib/pgxotel
```

## Usage

### Basic connection pool

```go
config, err := pgxpool.ParseConfig(os.Getenv("PGX_DATABASE_URL"))
if err != nil {
    panic(err)
}

config.ConnConfig.Tracer = pgxotel.New(
    pgxotel.WithScopeName("my-service"),
)

pool, err := pgxpool.NewWithConfig(context.Background(), config)
if err != nil {
    panic(err)
}
defer pool.Close()

// Register OpenTelemetry connection pool metrics
reg, err := pgxotel.RegisterPool(pool)
if err != nil {
    panic(err)
}
defer reg.Unregister()

rows, err := pool.Query(context.Background(), "SELECT * FROM customer")
if err != nil {
    panic(err)
}
defer rows.Close()
```

### Customizing what is traced (`With*` options)

Pass any combination of `Option`s to `pgxotel.New`:

```go
config.ConnConfig.Tracer = pgxotel.New(
    pgxotel.WithScopeName("my-service"),
    pgxotel.WithTracerProvider(myTracerProvider),
    pgxotel.WithSQL(true),
    pgxotel.WithArgs(true),
    pgxotel.WithPID(true),
    pgxotel.IgnoreEvent("Connect"),
    pgxotel.IgnoreSQLContains("SELECT 1"),
)
```

Available attribute options:

| Option | Default | Controls |
|---|---|---|
| `WithQueryName(bool)` | `true` | span name extraction from `-- name: <Name>` SQL comments |
| `WithConnectionInfo(bool)` | `true` | `db.namespace`, `server.address`, `server.port` |
| `WithCommandTag(bool)` | `true` | `db.operation.name` |
| `WithSQL(bool)` | `false` | sanitized `db.query.text` |
| `WithArgs(bool)` | `false` | bound query arguments (`db.query.parameter.<n>`) |
| `WithPID(bool)` | `false` | PostgreSQL backend process ID (`db.postgresql.pid`) |
| `WithErrorText(bool)` | `true` | an error's text: the `exception` event and the status description |

Additional configuration options:
- `WithTracerProvider(trace.TracerProvider)` — scoped tracer provider (resolves `otel.GetTracerProvider()` dynamically when nil/unset).
- `WithScopeName(string)` — instrumentation scope name passed to `TracerProvider.Tracer` and `MeterProvider.Meter` (default `"github.com/pgx-contrib/pgxotel"`).
- `WithTracerOptions(...trace.TracerOption)` — additional `trace.TracerOption`s.
- `WithMeterProvider(metric.MeterProvider)` — scoped meter provider for query metrics (resolves `otel.GetMeterProvider()` dynamically when nil/unset).
- `WithMeterOptions(...metric.MeterOption)` — additional `metric.MeterOption`s.
- `WithMetrics(bool)` — enables or disables query duration metrics (default `true`).
- `WithMetricBuckets([]float64)` — overrides explicit histogram bucket boundaries (in seconds) for `db.client.operation.duration` (default `{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10}`; `nil` or empty slices are ignored).
- `WithNameRegexp(*regexp.Regexp)` — custom SQL comment name extractor (default ``^\s*--\s+name:\s+(\w+)``; `nil` is ignored).
- `WithIgnoreErrors(...error)` — replaces the ignored errors list (defaults to `sql.ErrNoRows` and `pgx.ErrNoRows`; pass no arguments to record all errors).

PostgreSQL's error messages may quote a value of the query, even while `WithSQL`
and `WithArgs` are disabled. If your values are sensitive, use
`WithErrorText(false)`: a failed span keeps its `Error` status and
`db.response.status_code`, without the text.

### Named queries

Prefix any SQL string with `-- name: <Identifier>` to control the span name.
The comment is stripped from `db.query.text` automatically when `WithSQL(true)`
is enabled:

```go
rows, err := pool.Query(ctx,
    "-- name: ListActiveCustomers\nSELECT * FROM customer WHERE active = true",
)
```

This produces a span named `ListActiveCustomers` instead of `SELECT`.

### Filtering events

Filter options compose directly in `pgxotel.New` and prevent span creation for
suppressed events:

```go
tracer := pgxotel.New(
    pgxotel.IgnoreEvent("Connect", "Prepare"),
    pgxotel.IgnoreSQLContains("SELECT 1", "pg_stat"),
)
```

Built-in filter options: `WithFilter`, `Accept`, `Ignore`, `AcceptEvent`,
`IgnoreEvent`, `IgnoreSQLContains`.

Event message names: `"Connect"`, `"Prepare"`, `"Query"`, `"CopyFrom"`,
`"BatchStart"`, `"BatchQuery"`.

## Span attributes

| Attribute | Value | Enabled by |
| --- | --- | --- |
| `db.system.name` | `postgresql` | always |
| `db.namespace` | database name | `WithConnectionInfo` (default `true`) |
| `server.address` | host | `WithConnectionInfo` (default `true`) |
| `server.port` | port | `WithConnectionInfo` (default `true`) |
| `db.operation.name` | upper-cased `CommandTag` verb (e.g. `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `COPY`; omitted when empty) | `WithCommandTag` (default `true`) |
| `db.collection.name` | table name (CopyFrom only) | always on CopyFrom |
| `db.query.text` | sanitized SQL | `WithSQL` (default `false`) |
| `db.query.parameter.<n>` | 1-indexed query argument | `WithArgs` (default `false`) |
| `db.postgresql.pid` | backend PID | `WithPID` (default `false`) |
| `db.response.status_code` | PostgreSQL SQLSTATE (`*pgconn.PgError.Code`) | non-ignored `*pgconn.PgError` only |

## Metrics

### Query metrics (`QueryTracer`)

`QueryTracer` records `db.client.operation.duration` (`Float64Histogram`, unit
`"s"`) on `Query`, `CopyFrom`, and `Batch` operations using the same filters
and `WithIgnoreErrors` configuration as tracing.

| Attribute | Value | Controlled by |
| --- | --- | --- |
| `db.system.name` | `"postgresql"` | always |
| `db.namespace` | database name | `WithConnectionInfo` (default `true`) |
| `server.address` | host | `WithConnectionInfo` (default `true`) |
| `server.port` | port | `WithConnectionInfo` (default `true`) |
| `db.operation.name` | `-- name: <Name>`, first SQL keyword, `CommandTag` verb, or `"db.query"`; `"COPY"` for CopyFrom; `"BATCH"` for Batch | `WithQueryName` (`-- name:`), `WithCommandTag` (`CommandTag`), otherwise always |
| `db.collection.name` | table name (CopyFrom only) | always on CopyFrom |
| `error.type` | PostgreSQL SQLSTATE (`*pgconn.PgError`), `context.Canceled` / `context.DeadlineExceeded`, or unwrapped Go error type | non-ignored errors only |
| `db.response.status_code` | PostgreSQL SQLSTATE (`*pgconn.PgError.Code`) | non-ignored `*pgconn.PgError` only |

### Connection pool metrics (`RegisterPool`)

Register observable pool metrics with `pgxotel.RegisterPool(pool, opts...)`.
`pool.Stat()` is snapshotted once per collection callback. Call
`reg.Unregister()` during shutdown.

```go
reg, err := pgxotel.RegisterPool(
    pool,
    pgxotel.WithPoolMeterProvider(myMeterProvider),
    pgxotel.WithPoolName("orders-primary"),
    pgxotel.WithPoolAttributes(attribute.String("service.tier", "backend")),
)
if err != nil {
    panic(err)
}
defer reg.Unregister()
```

Available `PoolOption`s:
- `WithPoolMeterProvider(metric.MeterProvider)` — meter provider (default `otel.GetMeterProvider()`).
- `WithPoolScopeName(string)` — instrumentation scope name (default `"github.com/pgx-contrib/pgxotel"`; empty strings are ignored).
- `WithPoolMeterOptions(...metric.MeterOption)` — additional `metric.MeterOption`s.
- `WithPoolName(string)` — overrides `db.client.connection.pool.name` (defaults to database name, falling back to `host:port` or `"default"`).
- `WithPoolAttributes(...attribute.KeyValue)` — constant attributes added to all pool metrics.
- `WithPoolExtendedMetrics(bool)` — enables or disables the extended `pgx.pool.*` metrics below (default `true`).

All pool metrics include `db.system.name="postgresql"`, `db.namespace` (when
non-empty), `db.client.connection.pool.name`, and any attributes passed via
`WithPoolAttributes`.

Standard OTel instruments (always emitted):

| Instrument | Type | Unit | Attributes / Source |
| --- | --- | --- | --- |
| `db.client.connection.count` | `Int64ObservableUpDownCounter` | `{connection}` | `db.client.connection.state="idle"` (`IdleConns()`) and `"used"` (`AcquiredConns()`) |
| `db.client.connection.max` | `Int64ObservableUpDownCounter` | `{connection}` | `MaxConns()` |

Extended `pgxpool.Stat` instruments (enabled by default; disable via `WithPoolExtendedMetrics(false)`):

| Instrument | Type | Unit | Source |
| --- | --- | --- | --- |
| `pgx.pool.constructing_connections` | `Int64ObservableUpDownCounter` | `{connection}` | `ConstructingConns()` |
| `pgx.pool.new_connections` | `Int64ObservableCounter` | `{connection}` | `NewConnsCount()` |
| `pgx.pool.empty_acquires` | `Int64ObservableCounter` | `{acquire}` | `EmptyAcquireCount()` |
| `pgx.pool.canceled_acquires` | `Int64ObservableCounter` | `{acquire}` | `CanceledAcquireCount()` |
| `pgx.pool.max_lifetime_destroys` | `Int64ObservableCounter` | `{connection}` | `MaxLifetimeDestroyCount()` |
| `pgx.pool.max_idle_destroys` | `Int64ObservableCounter` | `{connection}` | `MaxIdleDestroyCount()` |
| `pgx.pool.acquire_duration` | `Float64ObservableCounter` | `s` | `AcquireDuration().Seconds()` |

## Development

### DevContainer

Open in VS Code with the Dev Containers extension. The environment provides Go,
PostgreSQL 18, and Nix automatically.

```
PGX_DATABASE_URL=postgres://vscode@postgres:5432/pgxotel?sslmode=disable
```

### Nix

```bash
nix develop          # enter shell with Go
go tool ginkgo run -r
```

### Run tests

```bash
# Unit tests only (no database required)
go tool ginkgo run -r

# With integration tests
export PGX_DATABASE_URL="postgres://localhost/pgxotel?sslmode=disable"
go tool ginkgo run -r
```

## License

[MIT](LICENSE)
