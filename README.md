# pgxotel

[![CI](https://github.com/pgx-contrib/pgxotel/actions/workflows/ci.yml/badge.svg)](https://github.com/pgx-contrib/pgxotel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pgx-contrib/pgxotel?include_prereleases)](https://github.com/pgx-contrib/pgxotel/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/pgx-contrib/pgxotel.svg)](https://pkg.go.dev/github.com/pgx-contrib/pgxotel)
[![License](https://img.shields.io/github/license/pgx-contrib/pgxotel)](LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![pgx](https://img.shields.io/badge/pgx-v5-blue)](https://github.com/jackc/pgx)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-enabled-blueviolet)](https://opentelemetry.io)

OpenTelemetry tracing for [pgx v5](https://github.com/jackc/pgx). Attach
`QueryTracer` to any `pgx.ConnConfig` or `pgxpool.Config` and configure which
attributes, errors, and events are traced using functional `Option`s (`With*`,
`Accept*`, `Ignore*`).

## Features

- Instruments all five pgx tracer interfaces: `QueryTracer`, `BatchTracer`,
  `ConnectTracer`, `PrepareTracer`, and `CopyFromTracer`
- Low-cardinality span names: extracts an explicit `-- name: Foo` comment or
  falls back to the first SQL keyword (`SELECT`, `INSERT`, …)
- Follows stable OpenTelemetry semantic conventions (`semconv/v1.40.0`):
  `db.system.name`, `db.namespace`, `db.operation.name`, `db.query.text`,
  `db.query.parameter.<n>`, `db.collection.name`, `server.address`,
  `server.port`
- Sensitive attributes (`db.query.text`, `db.query.parameter.<n>`,
  `db.postgresql.pid`) are **opt-in** and disabled by default
- Dynamic global `TracerProvider` resolution when `WithTracerProvider` is unset
- Composable event and SQL filters (`Accept*`, `Ignore*`) that skip span
  creation cleanly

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

Additional configuration options:
- `WithTracerProvider(trace.TracerProvider)` — scoped provider (resolves `otel.GetTracerProvider()` dynamically when nil/unset).
- `WithScopeName(string)` — instrumentation scope name passed to `TracerProvider.Tracer`.
- `WithTracerOptions(...trace.TracerOption)` — additional `trace.TracerOption`s.
- `WithNameRegexp(*regexp.Regexp)` — custom SQL comment name extractor.
- `WithIgnoreErrors(...error)` — replaces the ignored errors list (defaults to `sql.ErrNoRows` and `pgx.ErrNoRows`; pass no arguments to record all errors).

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
| `db.operation.name` | `SELECT` / `INSERT` / `UPDATE` / `DELETE` / `UNKNOWN` | `WithCommandTag` (default `true`) |
| `db.collection.name` | table name (CopyFrom only) | always on CopyFrom |
| `db.query.text` | sanitized SQL | `WithSQL` (default `false`) |
| `db.query.parameter.<n>` | 1-indexed query argument | `WithArgs` (default `false`) |
| `db.postgresql.pid` | backend PID | `WithPID` (default `false`) |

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
