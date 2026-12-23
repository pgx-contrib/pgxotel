package pgxotel

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"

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

// QueryTracer instruments pgx with OpenTelemetry tracing.
type QueryTracer struct {
	config *config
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
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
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
	t.stop(t.cfg(), span, data.Err)
}

// TracePrepareStart implements [pgx.PrepareTracer].
func (t *QueryTracer) TracePrepareStart(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "Prepare", data.SQL) {
		return clearSpan(ctx)
	}
	attrs := t.baseAttrs(cfg, connConfig(conn), conn)
	if kv := t.queryText(cfg, data.SQL); kv != nil {
		attrs = append(attrs, *kv)
	}
	ctx, _ = t.start(ctx, t.spanName(cfg, data.SQL), attrs)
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
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "Query", data.SQL) {
		return clearSpan(ctx)
	}
	attrs := t.baseAttrs(cfg, connConfig(conn), conn)
	if kv := t.queryText(cfg, data.SQL); kv != nil {
		attrs = append(attrs, *kv)
	}
	attrs = t.appendArgs(cfg, attrs, data.Args)
	ctx, _ = t.start(ctx, t.spanName(cfg, data.SQL), attrs)
	return ctx
}

// TraceQueryEnd implements [pgx.QueryTracer].
func (t *QueryTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	span := spanFromContext(ctx)
	if span == nil {
		return
	}
	cfg := t.cfg()
	if cfg.withCommandTag {
		span.SetAttributes(t.operationName(data.CommandTag))
	}
	t.stop(cfg, span, data.Err)
}

// TraceCopyFromStart implements [pgx.CopyFromTracer].
func (t *QueryTracer) TraceCopyFromStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "CopyFrom", "") {
		return clearSpan(ctx)
	}
	attrs := t.baseAttrs(cfg, connConfig(conn), conn)
	attrs = append(attrs, t.collection(data.TableName))
	ctx, _ = t.start(ctx, "Copy", attrs)
	return ctx
}

// TraceCopyFromEnd implements [pgx.CopyFromTracer].
func (t *QueryTracer) TraceCopyFromEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromEndData) {
	span := spanFromContext(ctx)
	if span == nil {
		return
	}
	cfg := t.cfg()
	if cfg.withCommandTag {
		span.SetAttributes(t.operationName(data.CommandTag))
	}
	t.stop(cfg, span, data.Err)
}

// TraceBatchStart implements [pgx.BatchTracer].
func (t *QueryTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "BatchStart", "") {
		return clearSpan(ctx)
	}
	ctx, _ = t.start(ctx, "BatchStart", t.baseAttrs(cfg, connConfig(conn), conn))
	return ctx
}

// TraceBatchQuery implements [pgx.BatchTracer].
func (t *QueryTracer) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return
	}
	cfg := t.cfg()
	if !t.shouldTrace(ctx, cfg, "BatchQuery", data.SQL) {
		return
	}
	attrs := t.baseAttrs(cfg, connConfig(conn), conn)
	if cfg.withCommandTag {
		attrs = append(attrs, t.operationName(data.CommandTag))
	}
	if kv := t.queryText(cfg, data.SQL); kv != nil {
		attrs = append(attrs, *kv)
	}
	attrs = t.appendArgs(cfg, attrs, data.Args)
	_, span := t.start(ctx, t.spanName(cfg, data.SQL), attrs)
	t.stop(cfg, span, data.Err)
}

// TraceBatchEnd implements [pgx.BatchTracer].
func (t *QueryTracer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	span := spanFromContext(ctx)
	if span == nil {
		return
	}
	t.stop(t.cfg(), span, data.Err)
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
	if cfg.withQueryName && cfg.nameRegexp != nil {
		if match := cfg.nameRegexp.FindStringSubmatch(sql); len(match) == 2 {
			return match[1]
		}
	}
	if match := keywordPattern.FindStringSubmatch(sanitizeSQL(sql)); len(match) == 2 {
		return strings.ToUpper(match[1])
	}
	return "db.query"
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
	if err == nil {
		return
	}
	for _, ignored := range cfg.ignoreErrors {
		if errors.Is(err, ignored) {
			return
		}
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

func (t *QueryTracer) baseAttrs(cfg *config, connCfg *pgx.ConnConfig, conn *pgx.Conn) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 5)
	attrs = append(attrs, semconv.DBSystemNamePostgreSQL)
	if cfg.withConnectionInfo && connCfg != nil {
		attrs = append(attrs,
			semconv.DBNamespace(connCfg.Database),
			semconv.ServerAddress(connCfg.Host),
			semconv.ServerPort(int(connCfg.Port)),
		)
	}
	if cfg.withPID && conn != nil && conn.PgConn() != nil {
		if pid := conn.PgConn().PID(); pid != 0 {
			attrs = append(attrs, attribute.Int64("db.postgresql.pid", int64(pid)))
		}
	}
	return attrs
}

func (t *QueryTracer) operationName(command pgconn.CommandTag) attribute.KeyValue {
	name := "UNKNOWN"
	switch {
	case command.Select():
		name = "SELECT"
	case command.Insert():
		name = "INSERT"
	case command.Delete():
		name = "DELETE"
	case command.Update():
		name = "UPDATE"
	}
	return semconv.DBOperationName(name)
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

func formatArg(arg any) string {
	v := reflect.ValueOf(arg)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return "<nil>"
		}
		v = v.Elem()
	}
	if !v.IsValid() || !v.CanInterface() {
		return fmt.Sprint(arg)
	}
	return fmt.Sprint(v.Interface())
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

// sanitizeSQL strips SQL comments and collapses the query to a single line.
func sanitizeSQL(query string) string {
	scanner := bufio.NewScanner(strings.NewReader(query))
	var b strings.Builder
	for scanner.Scan() {
		text := strings.TrimSpace(scanner.Text())
		if idx := strings.Index(text, "--"); idx == 0 {
			continue
		} else if idx > 0 {
			text = strings.TrimSpace(text[:idx])
		}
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
