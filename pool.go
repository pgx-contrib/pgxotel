package pgxotel

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	pgx "github.com/jackc/pgx/v5"
	pgxpool "github.com/jackc/pgx/v5/pgxpool"
	otel "go.opentelemetry.io/otel"
	attribute "go.opentelemetry.io/otel/attribute"
	metric "go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

const defaultPoolName = "default"

// PoolOption configures connection pool metric collection in [RegisterPool].
type PoolOption func(*poolConfig)

type poolConfig struct {
	meterProvider   metric.MeterProvider
	scopeName       string
	meterOptions    []metric.MeterOption
	poolName        string
	attributes      []attribute.KeyValue
	extendedMetrics bool
}

func newPoolConfig(opts ...PoolOption) *poolConfig {
	cfg := &poolConfig{
		scopeName:       defaultScopeName,
		extendedMetrics: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithPoolMeterProvider sets the [metric.MeterProvider] used by [RegisterPool].
// When nil or unset, [otel.GetMeterProvider] is used.
func WithPoolMeterProvider(mp metric.MeterProvider) PoolOption {
	return func(c *poolConfig) {
		c.meterProvider = mp
	}
}

// WithPoolScopeName sets the instrumentation scope name passed to
// [metric.MeterProvider.Meter] by [RegisterPool].
func WithPoolScopeName(name string) PoolOption {
	return func(c *poolConfig) {
		if name != "" {
			c.scopeName = name
		}
	}
}

// WithPoolMeterOptions appends additional [metric.MeterOption] values passed to
// [metric.MeterProvider.Meter] by [RegisterPool].
func WithPoolMeterOptions(opts ...metric.MeterOption) PoolOption {
	return func(c *poolConfig) {
		for _, opt := range opts {
			if opt != nil {
				c.meterOptions = append(c.meterOptions, opt)
			}
		}
	}
}

// WithPoolName overrides the "db.client.connection.pool.name" attribute emitted
// by [RegisterPool]. By default, the database name is used (falling back to
// host:port or "default" when empty).
func WithPoolName(name string) PoolOption {
	return func(c *poolConfig) {
		c.poolName = name
	}
}

// WithPoolAttributes appends constant attributes to all connection pool metrics
// emitted by [RegisterPool].
func WithPoolAttributes(attrs ...attribute.KeyValue) PoolOption {
	return func(c *poolConfig) {
		c.attributes = append(c.attributes, attrs...)
	}
}

// WithPoolExtendedMetrics enables or disables extended pgxpool.Stat metrics
// (pgx.pool.*) in [RegisterPool] (enabled by default). When disabled, only
// standard OpenTelemetry db.client.connection.* metrics are emitted.
func WithPoolExtendedMetrics(enabled bool) PoolOption {
	return func(c *poolConfig) {
		c.extendedMetrics = enabled
	}
}

type poolStatSnapshot interface {
	IdleConns() int32
	AcquiredConns() int32
	MaxConns() int32
	ConstructingConns() int32
	NewConnsCount() int64
	EmptyAcquireCount() int64
	CanceledAcquireCount() int64
	MaxLifetimeDestroyCount() int64
	MaxIdleDestroyCount() int64
	AcquireDuration() time.Duration
}

// RegisterPool registers OpenTelemetry observable metrics for pool.
//
// Inside a single [metric.Meter.RegisterCallback] invocation, pool.Stat() is
// snapshotted once so all gauges and counters observe a consistent state.
// Call Unregister on the returned [metric.Registration] during shutdown to
// stop metric collection.
func RegisterPool(pool *pgxpool.Pool, opts ...PoolOption) (metric.Registration, error) {
	if pool == nil {
		return nil, errors.New("pgxotel: pool must not be nil")
	}
	var connCfg *pgx.ConnConfig
	if poolCfg := pool.Config(); poolCfg != nil {
		connCfg = poolCfg.ConnConfig
	}
	return registerPool(func() poolStatSnapshot { return pool.Stat() }, connCfg, opts...)
}

func registerPool(statFn func() poolStatSnapshot, connCfg *pgx.ConnConfig, opts ...PoolOption) (metric.Registration, error) {
	cfg := newPoolConfig(opts...)
	mp := cfg.meterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meter := mp.Meter(cfg.scopeName, cfg.meterOptions...)

	connCount, err := meter.Int64ObservableUpDownCounter(
		"db.client.connection.count",
		metric.WithDescription("The number of connections that are currently in state described by the state attribute."),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	connMax, err := meter.Int64ObservableUpDownCounter(
		"db.client.connection.max",
		metric.WithDescription("The maximum number of open connections allowed."),
		metric.WithUnit("{connection}"),
	)
	if err != nil {
		return nil, err
	}

	observables := []metric.Observable{connCount, connMax}

	var (
		constructingConns  metric.Int64ObservableUpDownCounter
		newConns           metric.Int64ObservableCounter
		emptyAcquires      metric.Int64ObservableCounter
		canceledAcquires   metric.Int64ObservableCounter
		maxLifetimeDestroy metric.Int64ObservableCounter
		maxIdleDestroy     metric.Int64ObservableCounter
		acquireDuration    metric.Float64ObservableCounter
	)

	if cfg.extendedMetrics {
		if constructingConns, err = meter.Int64ObservableUpDownCounter(
			"pgx.pool.constructing_connections",
			metric.WithDescription("The number of connections with construction in progress."),
			metric.WithUnit("{connection}"),
		); err != nil {
			return nil, err
		}
		if newConns, err = meter.Int64ObservableCounter(
			"pgx.pool.new_connections",
			metric.WithDescription("The cumulative count of new connections opened."),
			metric.WithUnit("{connection}"),
		); err != nil {
			return nil, err
		}
		if emptyAcquires, err = meter.Int64ObservableCounter(
			"pgx.pool.empty_acquires",
			metric.WithDescription("The cumulative count of successful acquires that waited for a resource to be released or constructed because the pool was empty."),
			metric.WithUnit("{acquire}"),
		); err != nil {
			return nil, err
		}
		if canceledAcquires, err = meter.Int64ObservableCounter(
			"pgx.pool.canceled_acquires",
			metric.WithDescription("The cumulative count of acquires from the pool that were canceled by a context."),
			metric.WithUnit("{acquire}"),
		); err != nil {
			return nil, err
		}
		if maxLifetimeDestroy, err = meter.Int64ObservableCounter(
			"pgx.pool.max_lifetime_destroys",
			metric.WithDescription("The cumulative count of connections destroyed because they exceeded MaxConnLifetime."),
			metric.WithUnit("{connection}"),
		); err != nil {
			return nil, err
		}
		if maxIdleDestroy, err = meter.Int64ObservableCounter(
			"pgx.pool.max_idle_destroys",
			metric.WithDescription("The cumulative count of connections destroyed because they exceeded MaxConnIdleTime."),
			metric.WithUnit("{connection}"),
		); err != nil {
			return nil, err
		}
		if acquireDuration, err = meter.Float64ObservableCounter(
			"pgx.pool.acquire_duration",
			metric.WithDescription("The total duration of all successful acquires from the pool."),
			metric.WithUnit("s"),
		); err != nil {
			return nil, err
		}
		observables = append(observables,
			constructingConns,
			newConns,
			emptyAcquires,
			canceledAcquires,
			maxLifetimeDestroy,
			maxIdleDestroy,
			acquireDuration,
		)
	}

	baseAttrs := poolBaseAttrs(cfg, connCfg)
	baseOpt := metric.WithAttributeSet(attribute.NewSet(baseAttrs...))

	idleAttrs := make([]attribute.KeyValue, 0, len(baseAttrs)+1)
	idleAttrs = append(idleAttrs, baseAttrs...)
	idleAttrs = append(idleAttrs, semconv.DBClientConnectionStateIdle)
	idleOpt := metric.WithAttributeSet(attribute.NewSet(idleAttrs...))

	usedAttrs := make([]attribute.KeyValue, 0, len(baseAttrs)+1)
	usedAttrs = append(usedAttrs, baseAttrs...)
	usedAttrs = append(usedAttrs, semconv.DBClientConnectionStateUsed)
	usedOpt := metric.WithAttributeSet(attribute.NewSet(usedAttrs...))

	return meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		stat := statFn()
		if stat == nil {
			return nil
		}
		o.ObserveInt64(connCount, int64(stat.IdleConns()), idleOpt)
		o.ObserveInt64(connCount, int64(stat.AcquiredConns()), usedOpt)
		o.ObserveInt64(connMax, int64(stat.MaxConns()), baseOpt)

		if cfg.extendedMetrics {
			o.ObserveInt64(constructingConns, int64(stat.ConstructingConns()), baseOpt)
			o.ObserveInt64(newConns, stat.NewConnsCount(), baseOpt)
			o.ObserveInt64(emptyAcquires, stat.EmptyAcquireCount(), baseOpt)
			o.ObserveInt64(canceledAcquires, stat.CanceledAcquireCount(), baseOpt)
			o.ObserveInt64(maxLifetimeDestroy, stat.MaxLifetimeDestroyCount(), baseOpt)
			o.ObserveInt64(maxIdleDestroy, stat.MaxIdleDestroyCount(), baseOpt)
			o.ObserveFloat64(acquireDuration, stat.AcquireDuration().Seconds(), baseOpt)
		}
		return nil
	}, observables...)
}

func poolBaseAttrs(cfg *poolConfig, connCfg *pgx.ConnConfig) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 3+len(cfg.attributes))
	attrs = append(attrs, semconv.DBSystemNamePostgreSQL)
	if connCfg != nil && connCfg.Database != "" {
		attrs = append(attrs, semconv.DBNamespace(connCfg.Database))
	}
	attrs = append(attrs, semconv.DBClientConnectionPoolName(resolvePoolName(cfg, connCfg)))
	attrs = append(attrs, cfg.attributes...)
	return attrs
}

func resolvePoolName(cfg *poolConfig, connCfg *pgx.ConnConfig) string {
	if cfg.poolName != "" {
		return cfg.poolName
	}
	if connCfg != nil {
		if connCfg.Database != "" {
			return connCfg.Database
		}
		if connCfg.Host != "" {
			if connCfg.Port != 0 {
				return net.JoinHostPort(connCfg.Host, strconv.Itoa(int(connCfg.Port)))
			}
			return connCfg.Host
		}
	}
	return defaultPoolName
}
