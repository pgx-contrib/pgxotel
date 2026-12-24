package pgxotel

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"

	pgx "github.com/jackc/pgx/v5"
	pgconn "github.com/jackc/pgx/v5/pgconn"
	otel "go.opentelemetry.io/otel"
	attribute "go.opentelemetry.io/otel/attribute"
	codes "go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	trace "go.opentelemetry.io/otel/trace"
)

var (
	_ pgx.QueryTracer    = (*QueryTracer)(nil)
	_ pgx.BatchTracer    = (*QueryTracer)(nil)
	_ pgx.ConnectTracer  = (*QueryTracer)(nil)
	_ pgx.PrepareTracer  = (*QueryTracer)(nil)
	_ pgx.CopyFromTracer = (*QueryTracer)(nil)
)

type spanContextKey struct{}

// QueryTracer instruments pgx with OpenTelemetry tracing and metrics.
type QueryTracer struct {
	config    *config
	histCache atomic.Pointer[cachedHistogram]
}

// New returns a [QueryTracer] configured with the given options.
// With no options, it resolves [otel.GetTracerProvider] dynamically, extracts
// query names from "-- name:" comments, records connection info and command
// tags, ignores [sql.ErrNoRows] and [pgx.ErrNoRows], and keeps SQL text,
// query arguments, and backend PIDs disabled.
func New(opts ...Option) *QueryTracer {
	return &QueryTracer{
		config: newConfig(opts...),
	}
}

func (t *QueryTracer) cfg() *config {
	if t.config != nil {
		return t.config
	}
	return defaultConfig
}

// TraceConnectStart implements [pgx.ConnectTracer].
func (t *QueryTracer) TraceConnectStart(ctx context.Context, data pgx.TraceConnectStartData) context.Context {
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "Connect", "") {
		return clearSpan(ctx)
	}
	ctx, _ = t.start(ctx, "Connect", t.baseAttrs(cfg, data.ConnConfig, nil))
	return ctx
}

// TraceConnectEnd implements [pgx.ConnectTracer].
func (t *QueryTracer) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	span := spanFromContext(ctx)
	if span == nil {
		return
	}
	cfg := t.cfg()
	if cfg.withPID && data.Conn != nil && data.Conn.PgConn() != nil {
		if pid := data.Conn.PgConn().PID(); pid != 0 {
			span.SetAttributes(attribute.Int64("db.postgresql.pid", int64(pid)))
		}
	}
	t.stop(cfg, span, data.Err)
}

// TracePrepareStart implements [pgx.PrepareTracer].
func (t *QueryTracer) TracePrepareStart(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "Prepare", data.SQL) {
		return clearSpan(ctx)
	}
	attrs := t.baseAttrs(cfg, connConfig(conn), conn)
	name, _, kv := t.sqlSpanInfo(cfg, data.SQL)
	if kv != nil {
		attrs = append(attrs, *kv)
	}
	ctx, _ = t.start(ctx, name, attrs)
	return ctx
}

// TracePrepareEnd implements [pgx.PrepareTracer].
func (t *QueryTracer) TracePrepareEnd(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareEndData) {
	span := spanFromContext(ctx)
	if span == nil {
		return
	}
	t.stop(t.cfg(), span, data.Err)
}

// TraceQueryStart implements [pgx.QueryTracer].
func (t *QueryTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "Query", data.SQL) {
		return clearState(ctx)
	}
	connCfg := connConfig(conn)
	attrs := t.baseAttrs(cfg, connCfg, conn)
	name, metricOp, kv := t.sqlSpanInfo(cfg, data.SQL)
	if kv != nil {
		attrs = append(attrs, *kv)
	}
	attrs = t.appendArgs(cfg, attrs, data.Args)
	ctx, _ = t.start(ctx, name, attrs)
	ctx = t.startMetric(ctx, cfg, metricOp, t.metricBaseAttrs(cfg, connCfg))
	return ctx
}

// TraceQueryEnd implements [pgx.QueryTracer].
func (t *QueryTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	cfg := t.cfg()
	if span := spanFromContext(ctx); span != nil {
		if cfg.withCommandTag {
			if kv, ok := t.operationName(data.CommandTag); ok {
				span.SetAttributes(kv)
			}
		}
		t.stop(cfg, span, data.Err)
	}
	if ms := metricStateFromContext(ctx); ms != nil {
		opName := ms.opName
		if opName == "" {
			if cfg.withCommandTag {
				if verb, ok := commandTagVerb(data.CommandTag); ok {
					opName = verb
				}
			}
			if opName == "" {
				opName = "db.query"
			}
		}
		t.recordDuration(ctx, cfg, ms, opName, data.Err)
	}
}

// TraceCopyFromStart implements [pgx.CopyFromTracer].
func (t *QueryTracer) TraceCopyFromStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "CopyFrom", "") {
		return clearState(ctx)
	}
	connCfg := connConfig(conn)
	collectionAttr := t.collection(data.TableName)
	attrs := t.baseAttrs(cfg, connCfg, conn)
	attrs = append(attrs, collectionAttr)
	ctx, _ = t.start(ctx, "Copy", attrs)
	if cfg.withMetrics {
		metricAttrs := append(t.metricBaseAttrs(cfg, connCfg), collectionAttr)
		ctx = t.startMetric(ctx, cfg, "COPY", metricAttrs)
	} else {
		ctx = clearMetricState(ctx)
	}
	return ctx
}

// TraceCopyFromEnd implements [pgx.CopyFromTracer].
func (t *QueryTracer) TraceCopyFromEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromEndData) {
	cfg := t.cfg()
	if span := spanFromContext(ctx); span != nil {
		if cfg.withCommandTag {
			if kv, ok := t.operationName(data.CommandTag); ok {
				span.SetAttributes(kv)
			}
		}
		t.stop(cfg, span, data.Err)
	}
	if ms := metricStateFromContext(ctx); ms != nil {
		t.recordDuration(ctx, cfg, ms, ms.opName, data.Err)
	}
}

// TraceBatchStart implements [pgx.BatchTracer].
func (t *QueryTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "BatchStart", "") {
		return clearState(ctx)
	}
	connCfg := connConfig(conn)
	ctx, _ = t.start(ctx, "BatchStart", t.baseAttrs(cfg, connCfg, conn))
	ctx = t.startMetric(ctx, cfg, "BATCH", t.metricBaseAttrs(cfg, connCfg))
	return ctx
}

// TraceBatchQuery implements [pgx.BatchTracer].
func (t *QueryTracer) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "BatchQuery", data.SQL) {
		return
	}
	if data.Err != nil {
		if ms := metricStateFromContext(ctx); ms != nil && ms.batchErr == nil && !isIgnoredError(cfg, data.Err) {
			ms.batchErr = data.Err
		}
	}
	attrs := t.baseAttrs(cfg, connConfig(conn), conn)
	if cfg.withCommandTag {
		if kv, ok := t.operationName(data.CommandTag); ok {
			attrs = append(attrs, kv)
		}
	}
	name, _, kv := t.sqlSpanInfo(cfg, data.SQL)
	if kv != nil {
		attrs = append(attrs, *kv)
	}
	attrs = t.appendArgs(cfg, attrs, data.Args)
	_, span := t.start(ctx, name, attrs)
	t.stop(cfg, span, data.Err)
}

// TraceBatchEnd implements [pgx.BatchTracer].
func (t *QueryTracer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	cfg := t.cfg()
	if span := spanFromContext(ctx); span != nil {
		t.stop(cfg, span, data.Err)
	}
	if ms := metricStateFromContext(ctx); ms != nil {
		err := data.Err
		if err == nil || isIgnoredError(cfg, err) {
			err = ms.batchErr
		}
		t.recordDuration(ctx, cfg, ms, ms.opName, err)
	}
}

// tracer resolves the OpenTelemetry Tracer for the current call.
func (t *QueryTracer) tracer() trace.Tracer {
	cfg := t.cfg()
	p := cfg.tracerProvider
	if p == nil {
		p = otel.GetTracerProvider()
	}
	return p.Tracer(cfg.scopeName, cfg.tracerOptions...)
}

var keywordPattern = regexp.MustCompile(`(?i)^\s*(SELECT|INSERT|UPDATE|DELETE|COPY|CALL|EXECUTE|BEGIN|COMMIT|ROLLBACK|CREATE|DROP|ALTER|TRUNCATE|EXPLAIN)\b`)

// spanName returns a low-cardinality span name for a SQL string.
//
//   - "-- name: Foo" prefix (when WithQueryName is enabled) → "Foo"
//   - first SQL keyword (SELECT, INSERT, …) → upper-cased keyword
//   - anything else → "db.query"
func (t *QueryTracer) spanName(cfg *config, sql string) string {
	if name, ok := t.queryName(cfg, sql); ok {
		return name
	}
	return spanNameFromSQL(sanitizeSQL(sql))
}

func (t *QueryTracer) queryName(cfg *config, sql string) (string, bool) {
	if cfg.withQueryName && cfg.nameRegexp != nil {
		if match := cfg.nameRegexp.FindStringSubmatch(sql); len(match) >= 2 && match[1] != "" {
			return match[1], true
		}
	}
	return "", false
}

func sqlKeyword(sanitized string) (string, bool) {
	if match := keywordPattern.FindStringSubmatch(sanitized); len(match) >= 2 && match[1] != "" {
		return strings.ToUpper(match[1]), true
	}
	return "", false
}

func spanNameFromSQL(sanitized string) string {
	if kw, ok := sqlKeyword(sanitized); ok {
		return kw
	}
	return "db.query"
}

func (t *QueryTracer) sqlSpanInfo(cfg *config, rawSQL string) (spanName, metricOp string, textAttr *attribute.KeyValue) {
	var sanitized string
	if cfg.withSQL {
		sanitized = sanitizeSQL(rawSQL)
		kv := semconv.DBQueryText(sanitized)
		textAttr = &kv
	}
	if name, ok := t.queryName(cfg, rawSQL); ok {
		return name, name, textAttr
	}
	if !cfg.withSQL {
		sanitized = sanitizeSQL(rawSQL)
	}
	if kw, ok := sqlKeyword(sanitized); ok {
		return kw, kw, textAttr
	}
	return "db.query", "", textAttr
}

func (t *QueryTracer) shouldTrace(ctx context.Context, cfg *config, message, sql string) bool {
	if len(cfg.filters) == 0 {
		return true
	}
	event := Event{
		Message: message,
		SQL:     sql,
	}
	for _, filter := range cfg.filters {
		if !filter(ctx, event) {
			return false
		}
	}
	return true
}

func (t *QueryTracer) start(ctx context.Context, name string, attrs []attribute.KeyValue) (context.Context, trace.Span) {
	ctx, span := t.tracer().Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrs...),
	)
	return context.WithValue(ctx, spanContextKey{}, span), span
}

func (t *QueryTracer) stop(cfg *config, span trace.Span, err error) {
	defer span.End()
	if err == nil || isIgnoredError(cfg, err) {
		return
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code != "" {
		span.SetAttributes(semconv.DBResponseStatusCode(pgErr.Code))
	}
	if !cfg.withErrorText {
		span.SetStatus(codes.Error, "")
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

func (t *QueryTracer) baseAttrs(cfg *config, connCfg *pgx.ConnConfig, conn *pgx.Conn) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 5)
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
	if cfg.withPID && conn != nil && conn.PgConn() != nil {
		if pid := conn.PgConn().PID(); pid != 0 {
			attrs = append(attrs, attribute.Int64("db.postgresql.pid", int64(pid)))
		}
	}
	return attrs
}

func commandTagVerb(command pgconn.CommandTag) (string, bool) {
	tag := strings.TrimSpace(command.String())
	if tag == "" {
		return "", false
	}
	verb, _, _ := strings.Cut(tag, " ")
	return strings.ToUpper(verb), true
}

func (t *QueryTracer) operationName(command pgconn.CommandTag) (attribute.KeyValue, bool) {
	verb, ok := commandTagVerb(command)
	if !ok {
		return attribute.KeyValue{}, false
	}
	return semconv.DBOperationName(verb), true
}

func (t *QueryTracer) collection(name pgx.Identifier) attribute.KeyValue {
	return semconv.DBCollectionName(name.Sanitize())
}

// queryText returns a db.query.text attribute with the sanitized SQL when
// WithSQL is enabled, and nil otherwise.
func (t *QueryTracer) queryText(cfg *config, query string) *attribute.KeyValue {
	if !cfg.withSQL {
		return nil
	}
	kv := semconv.DBQueryText(sanitizeSQL(query))
	return &kv
}

func (t *QueryTracer) appendArgs(cfg *config, attrs []attribute.KeyValue, args []any) []attribute.KeyValue {
	if !cfg.withArgs || len(args) == 0 {
		return attrs
	}
	for i, arg := range args {
		attrs = append(attrs, semconv.DBQueryParameter(strconv.Itoa(i+1), formatArg(arg)))
	}
	return attrs
}

const maxByteArgLen = 64

func formatArg(arg any) string {
	if arg == nil {
		return "<nil>"
	}
	v := reflect.ValueOf(arg)
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return "<nil>"
	}
	if s, ok := arg.(fmt.Stringer); ok {
		return s.String()
	}
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return "<nil>"
		}
		if v.CanInterface() {
			if s, ok := v.Interface().(fmt.Stringer); ok {
				return s.String()
			}
		}
		v = v.Elem()
	}
	if !v.IsValid() || !v.CanInterface() {
		return fmt.Sprint(arg)
	}
	val := v.Interface()
	if s, ok := val.(fmt.Stringer); ok {
		return s.String()
	}
	if b, ok := val.([]byte); ok {
		if len(b) > maxByteArgLen {
			return fmt.Sprintf("%x... (%d bytes)", b[:maxByteArgLen], len(b))
		}
		return fmt.Sprintf("%x", b)
	}
	return fmt.Sprint(val)
}

func connConfig(conn *pgx.Conn) *pgx.ConnConfig {
	if conn == nil {
		return nil
	}
	return conn.Config()
}

func spanFromContext(ctx context.Context) trace.Span {
	span, _ := ctx.Value(spanContextKey{}).(trace.Span)
	return span
}

func clearSpan(ctx context.Context) context.Context {
	if ctx.Value(spanContextKey{}) != nil {
		return context.WithValue(ctx, spanContextKey{}, nil)
	}
	return ctx
}

func clearState(ctx context.Context) context.Context {
	return clearMetricState(clearSpan(ctx))
}

// sanitizeSQL strips SQL line comments outside single-quoted string literals
// and collapses the query to a single line without line-length limits.
func sanitizeSQL(query string) string {
	var b strings.Builder
	inQuote := false
	for line := range strings.SplitSeq(query, "\n") {
		text := strings.TrimSpace(line)
		text, inQuote = stripLineComment(text, inQuote)
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(text)
	}
	return b.String()
}

func stripLineComment(line string, inQuote bool) (string, bool) {
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '\'':
			if inQuote {
				if i+1 < len(line) && line[i+1] == '\'' {
					i++
					continue
				}
				inQuote = false
			} else {
				inQuote = true
			}
		case '-':
			if !inQuote && i+1 < len(line) && line[i+1] == '-' {
				return line[:i], false
			}
		}
	}
	return line, inQuote
}
