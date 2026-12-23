package pgxotel

import (
	"database/sql"
	"regexp"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
)

const defaultScopeName = "github.com/pgx-contrib/pgxotel"

// defaultNameRegexp is the default regular expression used to extract the
// operation name from a SQL query comment.
var defaultNameRegexp = regexp.MustCompile(`^\s*--\s+name:\s+(\w+)`)

// Option configures a [QueryTracer].
type Option func(*config)

type config struct {
	tracerProvider trace.TracerProvider
	scopeName      string
	tracerOptions  []trace.TracerOption
	nameRegexp     *regexp.Regexp

	withSQL            bool
	withArgs           bool
	withQueryName      bool
	withConnectionInfo bool
	withCommandTag     bool
	withPID            bool

	ignoreErrors []error
	filters      []Filter
}

var defaultConfig = newConfig()

func newConfig(opts ...Option) *config {
	cfg := &config{
		scopeName:          defaultScopeName,
		nameRegexp:         defaultNameRegexp,
		withQueryName:      true,
		withConnectionInfo: true,
		withCommandTag:     true,
		ignoreErrors:       []error{sql.ErrNoRows, pgx.ErrNoRows},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithTracerProvider sets the [trace.TracerProvider] used to create tracers.
// When nil or unset, [otel.GetTracerProvider] is resolved dynamically on each
// call.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(c *config) {
		c.tracerProvider = tp
	}
}

// WithScopeName sets the instrumentation scope name passed to
// [trace.TracerProvider.Tracer].
func WithScopeName(name string) Option {
	return func(c *config) {
		c.scopeName = name
	}
}

// WithTracerOptions appends additional [trace.TracerOption] values passed to
// [trace.TracerProvider.Tracer].
func WithTracerOptions(opts ...trace.TracerOption) Option {
	return func(c *config) {
		for _, opt := range opts {
			if opt != nil {
				c.tracerOptions = append(c.tracerOptions, opt)
			}
		}
	}
}

// WithNameRegexp overrides the regular expression used when [WithQueryName] is
// enabled. By default, leading "-- name: <Name>" SQL comments are matched.
// Passing nil is ignored.
func WithNameRegexp(re *regexp.Regexp) Option {
	return func(c *config) {
		if re != nil {
			c.nameRegexp = re
		}
	}
}

// WithSQL enables or disables recording the sanitized SQL statement as the
// "db.query.text" span attribute (disabled by default).
func WithSQL(enabled bool) Option {
	return func(c *config) {
		c.withSQL = enabled
	}
}

// WithArgs enables or disables recording bound query arguments as
// "db.query.parameter.<n>" span attributes with pointer values dereferenced
// (disabled by default).
func WithArgs(enabled bool) Option {
	return func(c *config) {
		c.withArgs = enabled
	}
}

// WithQueryName enables or disables extracting the span name from SQL comments
// matching the configured name regexp (enabled by default).
func WithQueryName(enabled bool) Option {
	return func(c *config) {
		c.withQueryName = enabled
	}
}

// WithConnectionInfo enables or disables recording connection attributes
// ("db.namespace", "server.address", "server.port") (enabled by default).
func WithConnectionInfo(enabled bool) Option {
	return func(c *config) {
		c.withConnectionInfo = enabled
	}
}

// WithCommandTag enables or disables recording the "db.operation.name" span
// attribute from the PostgreSQL command tag (enabled by default).
func WithCommandTag(enabled bool) Option {
	return func(c *config) {
		c.withCommandTag = enabled
	}
}

// WithPID enables or disables recording the PostgreSQL backend process ID as
// the "db.postgresql.pid" span attribute when available (disabled by default).
func WithPID(enabled bool) Option {
	return func(c *config) {
		c.withPID = enabled
	}
}

// WithIgnoreErrors replaces the list of errors that are not recorded as span
// errors. By default, [sql.ErrNoRows] and [pgx.ErrNoRows] are ignored. Calling
// WithIgnoreErrors with no arguments disables error ignoring so all non-nil
// errors are recorded. Errors are matched using [errors.Is].
func WithIgnoreErrors(errs ...error) Option {
	return func(c *config) {
		filtered := make([]error, 0, len(errs))
		for _, err := range errs {
			if err != nil {
				filtered = append(filtered, err)
			}
		}
		c.ignoreErrors = filtered
	}
}
