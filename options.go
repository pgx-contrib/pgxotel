package pgxotel

import (
	"database/sql"
	"regexp"
	"slices"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const defaultScopeName = "github.com/pgx-contrib/pgxotel"

// defaultMetricBuckets are the OpenTelemetry database semantic convention
// histogram bucket boundaries (in seconds) for db.client.operation.duration.
var defaultMetricBuckets = []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10}

// defaultNameRegexp is the default regular expression used to extract the
// operation name from a SQL query comment.
var defaultNameRegexp = regexp.MustCompile(`^\s*--\s+name:\s+(\w+)`)

// Option configures a [QueryTracer].
type Option func(*config)

type config struct {
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	scopeName      string
	tracerOptions  []trace.TracerOption
	meterOptions   []metric.MeterOption
	nameRegexp     *regexp.Regexp

	withSQL            bool
	withArgs           bool
	withQueryName      bool
	withConnectionInfo bool
	withCommandTag     bool
	withPID            bool
	withErrorText      bool
	withMetrics        bool
	metricBuckets      []float64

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
		withErrorText:      true,
		withMetrics:        true,
		metricBuckets:      defaultMetricBuckets,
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
// [trace.TracerProvider.Tracer] and [metric.MeterProvider.Meter].
func WithScopeName(name string) Option {
	return func(c *config) {
		c.scopeName = name
	}
}

// WithMeterProvider sets the [metric.MeterProvider] used to create meters for
// query metrics. When nil or unset, [otel.GetMeterProvider] is resolved
// dynamically.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(c *config) {
		c.meterProvider = mp
	}
}

// WithMeterOptions appends additional [metric.MeterOption] values passed to
// [metric.MeterProvider.Meter].
func WithMeterOptions(opts ...metric.MeterOption) Option {
	return func(c *config) {
		for _, opt := range opts {
			if opt != nil {
				c.meterOptions = append(c.meterOptions, opt)
			}
		}
	}
}

// WithMetrics enables or disables recording OpenTelemetry query duration
// metrics (db.client.operation.duration) on Query, CopyFrom, and Batch
// operations (enabled by default).
func WithMetrics(enabled bool) Option {
	return func(c *config) {
		c.withMetrics = enabled
	}
}

// WithMetricBuckets overrides the explicit histogram bucket boundaries (in
// seconds) for db.client.operation.duration. Passing nil or an empty slice is
// ignored, retaining the OpenTelemetry database semantic convention defaults.
func WithMetricBuckets(buckets []float64) Option {
	return func(c *config) {
		if len(buckets) > 0 {
			c.metricBuckets = slices.Clone(buckets)
		}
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

// WithErrorText enables or disables recording an error's text on spans, as the
// "exception" event and the status description (enabled by default).
//
// PostgreSQL's error messages may quote a value of the query, even while
// [WithSQL] and [WithArgs] are disabled. When disabled, a span that failed still
// has the Error status, and "db.response.status_code" when PostgreSQL
// answered the error.
func WithErrorText(enabled bool) Option {
	return func(c *config) {
		c.withErrorText = enabled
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
