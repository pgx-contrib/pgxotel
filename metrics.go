package pgxotel

import (
	"context"
	"errors"
	"reflect"
	"time"

	pgx "github.com/jackc/pgx/v5"
	pgconn "github.com/jackc/pgx/v5/pgconn"
	otel "go.opentelemetry.io/otel"
	attribute "go.opentelemetry.io/otel/attribute"
	metric "go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

const (
	metricOperationDurationName = "db.client.operation.duration"
	metricOperationDurationDesc = "Duration of database client operations."
)

type metricContextKey struct{}

type cachedHistogram struct {
	provider  metric.MeterProvider
	histogram metric.Float64Histogram
}

type metricState struct {
	startTime time.Time
	opName    string
	attrs     []attribute.KeyValue
	batchErr  error
}

func (t *QueryTracer) durationHistogram(cfg *config) metric.Float64Histogram {
	if !cfg.withMetrics {
		return nil
	}
	mp := cfg.meterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	if cached := t.histCache.Load(); cached != nil && sameProvider(cached.provider, mp) {
		return cached.histogram
	}
	meter := mp.Meter(cfg.scopeName, cfg.meterOptions...)
	h, err := meter.Float64Histogram(
		metricOperationDurationName,
		metric.WithDescription(metricOperationDurationDesc),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(cfg.metricBuckets...),
	)
	if err != nil {
		otel.Handle(err)
		return nil
	}
	t.histCache.Store(&cachedHistogram{
		provider:  mp,
		histogram: h,
	})
	return h
}

func sameProvider(a, b metric.MeterProvider) bool {
	if a == nil || b == nil {
		return a == b
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

func (t *QueryTracer) metricBaseAttrs(cfg *config, connCfg *pgx.ConnConfig) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 4)
	attrs = append(attrs, semconv.DBSystemNamePostgreSQL)
	if cfg.withConnectionInfo && connCfg != nil {
		if connCfg.Database != "" {
			attrs = append(attrs, semconv.DBNamespace(connCfg.Database))
		}
		if connCfg.Host != "" {
			attrs = append(attrs, semconv.ServerAddress(connCfg.Host))
		}
		if connCfg.Port != 0 {
			attrs = append(attrs, semconv.ServerPort(int(connCfg.Port)))
		}
	}
	return attrs
}

func (t *QueryTracer) startMetric(ctx context.Context, cfg *config, opName string, attrs []attribute.KeyValue) context.Context {
	if !cfg.withMetrics {
		return clearMetricState(ctx)
	}
	return context.WithValue(ctx, metricContextKey{}, &metricState{
		startTime: time.Now(),
		opName:    opName,
		attrs:     attrs,
	})
}

func (t *QueryTracer) recordDuration(ctx context.Context, cfg *config, ms *metricState, opName string, err error) {
	h := t.durationHistogram(cfg)
	if h == nil {
		return
	}
	attrs := make([]attribute.KeyValue, 0, len(ms.attrs)+3)
	attrs = append(attrs, ms.attrs...)
	if opName != "" {
		attrs = append(attrs, semconv.DBOperationName(opName))
	}
	if err != nil && !isIgnoredError(cfg, err) {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code != "" {
			attrs = append(attrs,
				semconv.ErrorTypeKey.String(pgErr.Code),
				semconv.DBResponseStatusCode(pgErr.Code),
			)
		} else {
			attrs = append(attrs, semconv.ErrorTypeKey.String(errorType(err)))
		}
	}
	h.Record(ctx, time.Since(ms.startTime).Seconds(), metric.WithAttributes(attrs...))
}

func metricStateFromContext(ctx context.Context) *metricState {
	ms, _ := ctx.Value(metricContextKey{}).(*metricState)
	return ms
}

func clearMetricState(ctx context.Context) context.Context {
	if ctx.Value(metricContextKey{}) != nil {
		return context.WithValue(ctx, metricContextKey{}, nil)
	}
	return ctx
}

func isIgnoredError(cfg *config, err error) bool {
	for _, ignored := range cfg.ignoreErrors {
		if errors.Is(err, ignored) {
			return true
		}
	}
	return false
}

func errorType(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "context.Canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "context.DeadlineExceeded"
	}
	inner := err
	for {
		unwrapped := errors.Unwrap(inner)
		if unwrapped == nil {
			break
		}
		inner = unwrapped
	}
	return reflect.TypeOf(inner).String()
}
