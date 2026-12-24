package pgxotel

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	pgx "github.com/jackc/pgx/v5"
	pgconn "github.com/jackc/pgx/v5/pgconn"
	pgxpool "github.com/jackc/pgx/v5/pgxpool"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	otel "go.opentelemetry.io/otel"
	attribute "go.opentelemetry.io/otel/attribute"
	codes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	tracetest "go.opentelemetry.io/otel/sdk/trace/tracetest"
	trace "go.opentelemetry.io/otel/trace"
)

// findSpanByName returns the first span with the given name, or nil.
func findSpanByName(spans tracetest.SpanStubs, name string) *tracetest.SpanStub {
	for i := range spans {
		if spans[i].Name == name {
			return &spans[i]
		}
	}
	return nil
}

// findAttr returns a pointer to the first attribute with the given key, or nil.
func findAttr(attrs []attribute.KeyValue, key string) *attribute.KeyValue {
	for i := range attrs {
		if string(attrs[i].Key) == key {
			return &attrs[i]
		}
	}
	return nil
}

type ptrStringer struct {
	val string
}

func (p *ptrStringer) String() string {
	return "ptr:" + p.val
}

var _ = Describe("pgxotel unit tests", func() {
	var (
		exporter *tracetest.InMemoryExporter
		tp       *sdktrace.TracerProvider
		qt       *QueryTracer
	)

	BeforeEach(func() {
		exporter = tracetest.NewInMemoryExporter()
		tp = sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
		otel.SetTracerProvider(tp)
		qt = New(WithScopeName("test-tracer"))
	})

	AfterEach(func() {
		Expect(tp.Shutdown(context.Background())).To(Succeed())
	})

	// -------------------------------------------------------------------------
	Describe("New() and zero-value QueryTracer", func() {
		It("safely supports a zero-value QueryTracer", func() {
			zero := &QueryTracer{}
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			ctx = zero.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "-- name: Ping\nSELECT 1"})
			zero.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			s := findSpanByName(exporter.GetSpans(), "Ping")
			Expect(s).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.system.name")).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.operation.name")).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.query.text")).To(BeNil())
		})

		It("safely ignores nil options", func() {
			t := New(nil, WithScopeName("nil-safe"), nil)
			Expect(t.cfg().scopeName).To(Equal("nil-safe"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("tracer() and provider options", func() {
		It("uses the default scope name when WithScopeName is not provided", func() {
			t := New()
			ctx := context.Background()

			qCtx := t.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			t.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			s := findSpanByName(exporter.GetSpans(), "SELECT")
			Expect(s).NotTo(BeNil())
			Expect(s.InstrumentationScope.Name).To(Equal("github.com/pgx-contrib/pgxotel"))
		})

		It("returns a non-nil tracer using the configured scope name and options", func() {
			t := New(
				WithScopeName("custom-scope"),
				WithTracerOptions(trace.WithInstrumentationVersion("1.2.3"), nil),
			)
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			_, span := t.start(ctx, "SELECT", nil)
			span.End()

			s := findSpanByName(exporter.GetSpans(), "SELECT")
			Expect(s).NotTo(BeNil())
			Expect(s.InstrumentationScope.Name).To(Equal("custom-scope"))
			Expect(s.InstrumentationScope.Version).To(Equal("1.2.3"))
		})

		It("uses WithTracerProvider when set", func() {
			exporter2 := tracetest.NewInMemoryExporter()
			tp2 := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter2))
			defer tp2.Shutdown(context.Background()) //nolint:errcheck

			qt2 := New(WithScopeName("scoped"), WithTracerProvider(tp2))
			ctx, parentSpan := tp2.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			_, span := qt2.start(ctx, "SELECT", nil)
			span.End()

			// span should appear in tp2's exporter, not the global one
			Expect(exporter2.GetSpans()).NotTo(BeEmpty())
			Expect(exporter.GetSpans()).To(BeEmpty())
		})

		It("resolves otel.GetTracerProvider dynamically when WithTracerProvider is unset", func() {
			exporter2 := tracetest.NewInMemoryExporter()
			tp2 := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter2))
			defer tp2.Shutdown(context.Background()) //nolint:errcheck

			// First call uses tp
			ctx1, parent1 := tp.Tracer("test").Start(context.Background(), "parent1")
			_, span1 := qt.start(ctx1, "First", nil)
			span1.End()
			parent1.End()
			Expect(findSpanByName(exporter.GetSpans(), "First")).NotTo(BeNil())

			// Swap global provider — qt should pick up tp2 immediately
			otel.SetTracerProvider(tp2)
			ctx2, parent2 := tp2.Tracer("test").Start(context.Background(), "parent2")
			_, span2 := qt.start(ctx2, "Second", nil)
			span2.End()
			parent2.End()
			Expect(findSpanByName(exporter2.GetSpans(), "Second")).NotTo(BeNil())
		})
	})

	// -------------------------------------------------------------------------
	Describe("spanName() and query name options", func() {
		DescribeTable("derives low-cardinality names",
			func(sql, expected string) {
				Expect(qt.spanName(qt.cfg(), sql)).To(Equal(expected))
			},
			Entry("-- name: comment", "-- name: FindUser\nSELECT 1", "FindUser"),
			Entry("leading newline before -- name: comment", "\n  -- name: LeadingNewline\nSELECT 1", "LeadingNewline"),
			Entry("SELECT keyword", "SELECT id FROM users", "SELECT"),
			Entry("INSERT keyword", "INSERT INTO users VALUES ($1)", "INSERT"),
			Entry("UPDATE keyword", "UPDATE users SET name=$1", "UPDATE"),
			Entry("DELETE keyword", "DELETE FROM users WHERE id=$1", "DELETE"),
			Entry("lowercase select", "select * from t", "SELECT"),
			Entry("mixed-case begin", "Begin", "BEGIN"),
			Entry("unrecognised SQL falls back", "VACUUM ANALYZE users", "db.query"),
			Entry("empty string falls back", "", "db.query"),
		)

		It("skips comment name extraction when WithQueryName(false)", func() {
			t := New(WithQueryName(false))
			Expect(t.spanName(t.cfg(), "-- name: FindUser\nSELECT 1")).To(Equal("SELECT"))
		})

		It("supports custom regexp via WithNameRegexp with multiple capture groups and ignores nil", func() {
			re := regexp.MustCompile(`/\*\s*op:\s*(\w+)(?::(\w+))?\s*\*/`)
			t := New(WithNameRegexp(re), WithNameRegexp(nil))
			Expect(t.spanName(t.cfg(), "/* op: LoadOrder:v2 */ SELECT 1")).To(Equal("LoadOrder"))
			Expect(t.spanName(t.cfg(), "-- name: Ignored\nSELECT 1")).To(Equal("SELECT"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("start()", func() {
		It("creates a span with the exact name provided", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			_, span := qt.start(ctx, "Connect", nil)
			span.End()

			Expect(findSpanByName(exporter.GetSpans(), "Connect")).NotTo(BeNil())
		})

		It("sets SpanKindClient on every created span", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			_, span := qt.start(ctx, "SELECT", nil)
			span.End()

			s := findSpanByName(exporter.GetSpans(), "SELECT")
			Expect(s).NotTo(BeNil())
			Expect(s.SpanKind).To(Equal(trace.SpanKindClient))
		})

		It("attaches provided attributes to the span", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			attrs := []attribute.KeyValue{attribute.String("db.namespace", "testdb")}
			_, span := qt.start(ctx, "SELECT", attrs)
			span.End()

			s := findSpanByName(exporter.GetSpans(), "SELECT")
			Expect(s).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.namespace")).NotTo(BeNil())
		})
	})

	// -------------------------------------------------------------------------
	Describe("stop() and WithIgnoreErrors", func() {
		makeSpan := func() trace.Span {
			_, span := tp.Tracer("test").Start(context.Background(), "op")
			return span
		}

		It("ends span with codes.Unset when err is nil", func() {
			qt.stop(qt.cfg(), makeSpan(), nil)
			Expect(exporter.GetSpans()[0].Status.Code).To(Equal(codes.Unset))
		})

		It("does NOT record error for sql.ErrNoRows by default", func() {
			qt.stop(qt.cfg(), makeSpan(), sql.ErrNoRows)
			s := exporter.GetSpans()[0]
			Expect(s.Status.Code).To(Equal(codes.Unset))
			for _, e := range s.Events {
				Expect(e.Name).NotTo(Equal("exception"))
			}
		})

		It("does NOT record error for pgx.ErrNoRows (or wrapped) by default", func() {
			qt.stop(qt.cfg(), makeSpan(), fmt.Errorf("lookup: %w", pgx.ErrNoRows))
			s := exporter.GetSpans()[0]
			Expect(s.Status.Code).To(Equal(codes.Unset))
			for _, e := range s.Events {
				Expect(e.Name).NotTo(Equal("exception"))
			}
		})

		It("records error and sets codes.Error for any other error", func() {
			qt.stop(qt.cfg(), makeSpan(), errors.New("connection refused"))
			s := exporter.GetSpans()[0]
			Expect(s.Status.Code).To(Equal(codes.Error))
			Expect(s.Status.Description).To(Equal("connection refused"))
			var hasException bool
			for _, e := range s.Events {
				if e.Name == "exception" {
					hasException = true
				}
			}
			Expect(hasException).To(BeTrue())
		})

		It("records db.response.status_code when error is a *pgconn.PgError", func() {
			pgErr := fmt.Errorf("insert failed: %w", &pgconn.PgError{Code: "23505", Message: "duplicate key value"})
			qt.stop(qt.cfg(), makeSpan(), pgErr)
			s := exporter.GetSpans()[0]
			Expect(s.Status.Code).To(Equal(codes.Error))
			codeAttr := findAttr(s.Attributes, "db.response.status_code")
			Expect(codeAttr).NotTo(BeNil())
			Expect(codeAttr.Value.AsString()).To(Equal("23505"))
		})

		It("keeps the error's text out of the span with WithErrorText(false)", func() {
			t := New(WithErrorText(false))
			t.stop(t.cfg(), makeSpan(), &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type uuid: "secret"`})
			s := exporter.GetSpans()[0]
			Expect(s.Status).To(Equal(sdktrace.Status{Code: codes.Error}))
			Expect(s.Events).To(BeEmpty())
			Expect(findAttr(s.Attributes, "db.response.status_code").Value.AsString()).To(Equal("22P02"))
			Expect(fmt.Sprintf("%+v", s.Attributes)).NotTo(ContainSubstring("secret"))
		})

		It("does NOT record an ignored error with WithErrorText(false)", func() {
			t := New(WithErrorText(false))
			t.stop(t.cfg(), makeSpan(), pgx.ErrNoRows)
			Expect(exporter.GetSpans()[0].Status.Code).To(Equal(codes.Unset))
		})

		It("replaces ignored errors with WithIgnoreErrors", func() {
			customErr := errors.New("custom benign")
			t := New(WithIgnoreErrors(nil, customErr))

			// customErr is ignored
			t.stop(t.cfg(), makeSpan(), customErr)
			Expect(exporter.GetSpans()[0].Status.Code).To(Equal(codes.Unset))

			// pgx.ErrNoRows is no longer ignored
			exporter.Reset()
			t.stop(t.cfg(), makeSpan(), pgx.ErrNoRows)
			Expect(exporter.GetSpans()[0].Status.Code).To(Equal(codes.Error))
		})

		It("records all errors when WithIgnoreErrors() is called with no arguments", func() {
			t := New(WithIgnoreErrors())
			t.stop(t.cfg(), makeSpan(), sql.ErrNoRows)
			Expect(exporter.GetSpans()[0].Status.Code).To(Equal(codes.Error))
		})
	})

	// -------------------------------------------------------------------------
	Describe("baseAttrs() and WithConnectionInfo / WithPID", func() {
		var connConfig *pgx.ConnConfig

		BeforeEach(func() {
			var err error
			connConfig, err = pgx.ParseConfig("host=db.example.com port=5433 user=testuser password=secret dbname=testdb")
			Expect(err).NotTo(HaveOccurred())
		})

		It("returns db.system.name = postgresql and connection info by default", func() {
			attrs := qt.baseAttrs(qt.cfg(), connConfig, nil)

			a := findAttr(attrs, "db.system.name")
			Expect(a).NotTo(BeNil())
			Expect(a.Value.AsString()).To(Equal("postgresql"))

			a = findAttr(attrs, "db.namespace")
			Expect(a).NotTo(BeNil())
			Expect(a.Value.AsString()).To(Equal("testdb"))

			a = findAttr(attrs, "server.address")
			Expect(a).NotTo(BeNil())
			Expect(a.Value.AsString()).To(Equal("db.example.com"))

			a = findAttr(attrs, "server.port")
			Expect(a).NotTo(BeNil())
			Expect(a.Value.AsInt64()).To(Equal(int64(5433)))

			Expect(findAttr(attrs, "db.user")).To(BeNil())
			Expect(findAttr(attrs, "db.connection_string")).To(BeNil())
		})

		It("omits connection info when WithConnectionInfo(false)", func() {
			t := New(WithConnectionInfo(false))
			attrs := t.baseAttrs(t.cfg(), connConfig, nil)

			Expect(findAttr(attrs, "db.system.name")).NotTo(BeNil())
			Expect(findAttr(attrs, "db.namespace")).To(BeNil())
			Expect(findAttr(attrs, "server.address")).To(BeNil())
			Expect(findAttr(attrs, "server.port")).To(BeNil())
		})

		It("omits empty database, host, and zero port in baseAttrs", func() {
			emptyCfg := &pgx.ConnConfig{}
			attrs := qt.baseAttrs(qt.cfg(), emptyCfg, nil)

			Expect(findAttr(attrs, "db.system.name")).NotTo(BeNil())
			Expect(findAttr(attrs, "db.namespace")).To(BeNil())
			Expect(findAttr(attrs, "server.address")).To(BeNil())
			Expect(findAttr(attrs, "server.port")).To(BeNil())
		})

		It("safely handles WithPID(true) when conn is nil", func() {
			t := New(WithPID(true))
			attrs := t.baseAttrs(t.cfg(), connConfig, nil)
			Expect(findAttr(attrs, "db.postgresql.pid")).To(BeNil())
		})
	})

	// -------------------------------------------------------------------------
	Describe("operationName() and WithCommandTag", func() {
		DescribeTable("maps CommandTag to db.operation.name",
			func(tagStr, expectedOp string, expectedOK bool) {
				kv, ok := qt.operationName(pgconn.NewCommandTag(tagStr))
				Expect(ok).To(Equal(expectedOK))
				if expectedOK {
					Expect(string(kv.Key)).To(Equal("db.operation.name"))
					Expect(kv.Value.AsString()).To(Equal(expectedOp))
				}
			},
			Entry("SELECT", "SELECT 5", "SELECT", true),
			Entry("INSERT", "INSERT 0 1", "INSERT", true),
			Entry("UPDATE", "UPDATE 3", "UPDATE", true),
			Entry("DELETE", "DELETE 2", "DELETE", true),
			Entry("COPY", "COPY 10", "COPY", true),
			Entry("BEGIN", "BEGIN", "BEGIN", true),
			Entry("COMMIT", "COMMIT", "COMMIT", true),
			Entry("CREATE TABLE", "CREATE TABLE", "CREATE", true),
			Entry("TRUNCATE TABLE", "TRUNCATE TABLE", "TRUNCATE", true),
			Entry("empty tag omitted", "", "", false),
			Entry("whitespace-only tag omitted", "   ", "", false),
		)

		It("omits db.operation.name when CommandTag is empty", func() {
			ctx := context.Background()

			qCtx := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("")})

			s := findSpanByName(exporter.GetSpans(), "SELECT")
			Expect(s).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.operation.name")).To(BeNil())
		})

		It("omits db.operation.name when WithCommandTag(false)", func() {
			t := New(WithCommandTag(false))
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			qCtx := t.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			t.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			s := findSpanByName(exporter.GetSpans(), "SELECT")
			Expect(s).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.operation.name")).To(BeNil())
		})
	})

	// -------------------------------------------------------------------------
	Describe("collection()", func() {
		DescribeTable("returns db.collection.name with sanitized identifier",
			func(parts []string, expected string) {
				kv := qt.collection(pgx.Identifier(parts))
				Expect(string(kv.Key)).To(Equal("db.collection.name"))
				Expect(kv.Value.AsString()).To(Equal(expected))
			},
			Entry("single part", []string{"users"}, `"users"`),
			Entry("schema qualified", []string{"public", "orders"}, `"public"."orders"`),
		)
	})

	// -------------------------------------------------------------------------
	Describe("sanitizeSQL()", func() {
		DescribeTable("strips comments and joins lines",
			func(input, expected string) {
				Expect(sanitizeSQL(input)).To(Equal(expected))
			},
			Entry("plain single-line SQL",
				"SELECT id FROM users",
				"SELECT id FROM users",
			),
			Entry("full-line comment stripped",
				"-- this is a comment\nSELECT 1",
				"SELECT 1",
			),
			Entry("inline comment stripped",
				"SELECT 1 -- inline comment",
				"SELECT 1",
			),
			Entry("multi-line SQL joined",
				"SELECT id\nFROM users\nWHERE id = $1",
				"SELECT id FROM users WHERE id = $1",
			),
			Entry("-- name: comment stripped, SQL preserved",
				"-- name: FindUser\nSELECT * FROM users WHERE id = $1",
				"SELECT * FROM users WHERE id = $1",
			),
			Entry("all-comment query returns empty string",
				"-- just a comment\n-- another comment",
				"",
			),
			Entry("empty lines ignored",
				"SELECT id\n\n   \nFROM users",
				"SELECT id FROM users",
			),
			Entry("preserves -- inside single-quoted string literal",
				"SELECT '-- not a comment' -- real comment",
				"SELECT '-- not a comment'",
			),
			Entry("handles escaped single quotes with -- inside literal",
				"SELECT 'it''s -- still a string' -- trailing comment",
				"SELECT 'it''s -- still a string'",
			),
			Entry("handles empty single-quoted literal before comment",
				"SELECT '' -- comment after empty string",
				"SELECT ''",
			),
		)

		It("handles lines longer than 64 KiB without truncation", func() {
			longVal := strings.Repeat("a", 70*1024)
			input := fmt.Sprintf("SELECT '%s' -- trailing comment\nFROM dual", longVal)
			got := sanitizeSQL(input)
			Expect(got).To(Equal(fmt.Sprintf("SELECT '%s' FROM dual", longVal)))
		})
	})

	// -------------------------------------------------------------------------
	Describe("queryText() and WithSQL", func() {
		It("returns nil when WithSQL is false (default)", func() {
			Expect(qt.queryText(qt.cfg(), "SELECT 1")).To(BeNil())
		})

		It("returns db.query.text with sanitized SQL when WithSQL(true)", func() {
			t := New(WithSQL(true))
			kv := t.queryText(t.cfg(), "-- name: Foo\nSELECT 1 -- inline")
			Expect(kv).NotTo(BeNil())
			Expect(string(kv.Key)).To(Equal("db.query.text"))
			Expect(kv.Value.AsString()).To(Equal("SELECT 1"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("appendArgs() and WithArgs", func() {
		It("does not attach args by default", func() {
			attrs := qt.appendArgs(qt.cfg(), nil, []any{42, "alice"})
			Expect(attrs).To(BeEmpty())
		})

		It("attaches db.query.parameter.<n> attributes with pointers dereferenced when WithArgs(true)", func() {
			t := New(WithArgs(true))
			name := "alice"
			var nilPtr *int
			num := 7
			numPtr := &num
			numPtrPtr := &numPtr

			attrs := t.appendArgs(t.cfg(), nil, []any{&name, nilPtr, numPtrPtr, nil})
			Expect(attrs).To(HaveLen(4))
			Expect(findAttr(attrs, "db.query.parameter.1").Value.AsString()).To(Equal("alice"))
			Expect(findAttr(attrs, "db.query.parameter.2").Value.AsString()).To(Equal("<nil>"))
			Expect(findAttr(attrs, "db.query.parameter.3").Value.AsString()).To(Equal("7"))
			Expect(findAttr(attrs, "db.query.parameter.4").Value.AsString()).To(Equal("<nil>"))
		})

		It("uses pointer-receiver fmt.Stringer before dereferencing and truncates >64 byte slices", func() {
			t := New(WithArgs(true))
			ps := &ptrStringer{val: "custom-stringer"}
			var nilPS *ptrStringer
			shortBytes := []byte{0xde, 0xad, 0xbe, 0xef}
			longBytes := make([]byte, 80)
			for i := range longBytes {
				longBytes[i] = byte(i)
			}

			attrs := t.appendArgs(t.cfg(), nil, []any{ps, nilPS, shortBytes, longBytes})
			Expect(attrs).To(HaveLen(4))
			Expect(findAttr(attrs, "db.query.parameter.1").Value.AsString()).To(Equal("ptr:custom-stringer"))
			Expect(findAttr(attrs, "db.query.parameter.2").Value.AsString()).To(Equal("<nil>"))
			Expect(findAttr(attrs, "db.query.parameter.3").Value.AsString()).To(Equal("deadbeef"))
			longFormatted := findAttr(attrs, "db.query.parameter.4").Value.AsString()
			Expect(longFormatted).To(HaveSuffix("... (80 bytes)"))
			Expect(len(longFormatted)).To(Equal(64*2 + len("... (80 bytes)")))
		})
	})

	// -------------------------------------------------------------------------
	Describe("TraceConnectStart / TraceConnectEnd", func() {
		var connConfig *pgx.ConnConfig

		BeforeEach(func() {
			var err error
			connConfig, err = pgx.ParseConfig("host=localhost user=test password=secret dbname=db")
			Expect(err).NotTo(HaveOccurred())
		})

		It("creates a root span when no parent span exists in context", func() {
			ctx := context.Background()
			ctx = qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{ConnConfig: connConfig})
			qt.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})

			s := findSpanByName(exporter.GetSpans(), "Connect")
			Expect(s).NotTo(BeNil())
			Expect(s.Parent.IsValid()).To(BeFalse())
			Expect(s.SpanKind).To(Equal(trace.SpanKindClient))
		})

		It("recording parent creates a child span named Connect with SpanKindClient", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			ctx = qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{ConnConfig: connConfig})
			qt.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})

			s := findSpanByName(exporter.GetSpans(), "Connect")
			Expect(s).NotTo(BeNil())
			Expect(s.SpanKind).To(Equal(trace.SpanKindClient))
		})

		It("span carries server.address and db.namespace attributes", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			ctx = qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{ConnConfig: connConfig})
			qt.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})

			s := findSpanByName(exporter.GetSpans(), "Connect")
			Expect(s).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "server.address")).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.namespace")).NotTo(BeNil())
			Expect(findAttr(s.Attributes, "db.connection_string")).To(BeNil())
		})

		It("TraceConnectEnd with nil error → codes.Unset", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			ctx = qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{ConnConfig: connConfig})
			qt.TraceConnectEnd(ctx, pgx.TraceConnectEndData{Err: nil})

			s := findSpanByName(exporter.GetSpans(), "Connect")
			Expect(s).NotTo(BeNil())
			Expect(s.Status.Code).To(Equal(codes.Unset))
		})

		It("TraceConnectEnd with error → codes.Error + description", func() {
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			connErr := errors.New("dial tcp: connection refused")
			ctx = qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{ConnConfig: connConfig})
			qt.TraceConnectEnd(ctx, pgx.TraceConnectEndData{Err: connErr})

			s := findSpanByName(exporter.GetSpans(), "Connect")
			Expect(s).NotTo(BeNil())
			Expect(s.Status.Code).To(Equal(codes.Error))
			Expect(s.Status.Description).To(Equal("dial tcp: connection refused"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("TracePrepare / TraceQuery / TraceCopyFrom / TraceBatch unit paths", func() {
		It("creates root spans without a parent span when TracerProvider samples", func() {
			ctx := context.Background()

			pCtx := qt.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{SQL: "SELECT 1"})
			qt.TracePrepareEnd(pCtx, nil, pgx.TracePrepareEndData{})

			qCtx := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			cCtx := qt.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"users"}})
			qt.TraceCopyFromEnd(cCtx, nil, pgx.TraceCopyFromEndData{CommandTag: pgconn.NewCommandTag("COPY 2")})

			bCtx := qt.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{})
			qt.TraceBatchQuery(bCtx, nil, pgx.TraceBatchQueryData{SQL: "INSERT INTO t VALUES (1)", CommandTag: pgconn.NewCommandTag("INSERT 0 1")})
			qt.TraceBatchEnd(bCtx, nil, pgx.TraceBatchEndData{})

			spans := exporter.GetSpans()
			Expect(spans).To(HaveLen(5))
			for _, s := range spans {
				if s.Name != "INSERT" {
					Expect(s.Parent.IsValid()).To(BeFalse())
				}
			}
		})

		It("exports no spans when TracerProvider uses NeverSample", func() {
			neverExporter := tracetest.NewInMemoryExporter()
			neverTP := sdktrace.NewTracerProvider(
				sdktrace.WithSampler(sdktrace.NeverSample()),
				sdktrace.WithSyncer(neverExporter),
			)
			defer neverTP.Shutdown(context.Background()) //nolint:errcheck

			t := New(WithTracerProvider(neverTP))
			ctx := context.Background()

			qCtx := t.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			t.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			Expect(neverExporter.GetSpans()).To(BeEmpty())
		})

		It("records Prepare, Query, CopyFrom, and Batch spans with configured options", func() {
			t := New(WithSQL(true), WithArgs(true))
			ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
			defer parentSpan.End()

			pCtx := t.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{SQL: "-- name: PrepUser\nSELECT $1"})
			t.TracePrepareEnd(pCtx, nil, pgx.TracePrepareEndData{})

			qCtx := t.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT $1", Args: []any{"v1"}})
			t.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			cCtx := t.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"public", "users"}})
			t.TraceCopyFromEnd(cCtx, nil, pgx.TraceCopyFromEndData{CommandTag: pgconn.NewCommandTag("COPY 3")})

			bCtx := t.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{})
			t.TraceBatchQuery(bCtx, nil, pgx.TraceBatchQueryData{
				SQL:        "INSERT INTO t VALUES ($1)",
				Args:       []any{99},
				CommandTag: pgconn.NewCommandTag("INSERT 0 1"),
			})
			t.TraceBatchEnd(bCtx, nil, pgx.TraceBatchEndData{})

			spans := exporter.GetSpans()

			prepSpan := findSpanByName(spans, "PrepUser")
			Expect(prepSpan).NotTo(BeNil())
			Expect(findAttr(prepSpan.Attributes, "db.query.text").Value.AsString()).To(Equal("SELECT $1"))

			querySpan := findSpanByName(spans, "SELECT")
			Expect(querySpan).NotTo(BeNil())
			Expect(findAttr(querySpan.Attributes, "db.query.text").Value.AsString()).To(Equal("SELECT $1"))
			Expect(findAttr(querySpan.Attributes, "db.query.parameter.1").Value.AsString()).To(Equal("v1"))
			Expect(findAttr(querySpan.Attributes, "db.operation.name").Value.AsString()).To(Equal("SELECT"))

			copySpan := findSpanByName(spans, "Copy")
			Expect(copySpan).NotTo(BeNil())
			Expect(findAttr(copySpan.Attributes, "db.collection.name").Value.AsString()).To(Equal(`"public"."users"`))
			Expect(findAttr(copySpan.Attributes, "db.operation.name").Value.AsString()).To(Equal("COPY"))

			batchSpan := findSpanByName(spans, "BatchStart")
			Expect(batchSpan).NotTo(BeNil())

			batchQuerySpan := findSpanByName(spans, "INSERT")
			Expect(batchQuerySpan).NotTo(BeNil())
			Expect(findAttr(batchQuerySpan.Attributes, "db.query.text").Value.AsString()).To(Equal("INSERT INTO t VALUES ($1)"))
			Expect(findAttr(batchQuerySpan.Attributes, "db.query.parameter.1").Value.AsString()).To(Equal("99"))
			Expect(findAttr(batchQuerySpan.Attributes, "db.operation.name").Value.AsString()).To(Equal("INSERT"))
		})
	})

	// -------------------------------------------------------------------------
	Describe("Integration", Ordered, func() {
		var (
			pool    *pgxpool.Pool
			intCtx  context.Context
			intSpan trace.Span
		)

		BeforeAll(func() {
			if os.Getenv("PGX_DATABASE_URL") == "" {
				Skip("PGX_DATABASE_URL not set")
			}

			config, err := pgxpool.ParseConfig(os.Getenv("PGX_DATABASE_URL"))
			Expect(err).NotTo(HaveOccurred())

			// Use a dedicated tracer with WithSQL(true) and WithPID(true) so
			// integration tests can verify db.query.text and db.postgresql.pid.
			config.ConnConfig.Tracer = New(
				WithScopeName("integration-tracer"),
				WithSQL(true),
				WithPID(true),
			)

			pool, err = pgxpool.NewWithConfig(context.Background(), config)
			Expect(err).NotTo(HaveOccurred())
		})

		AfterAll(func() {
			if pool != nil {
				pool.Close()
			}
		})

		BeforeEach(func() {
			intCtx, intSpan = tp.Tracer("test").Start(context.Background(), "parent")
			exporter.Reset()
		})

		AfterEach(func() {
			intSpan.End()
		})

		Describe("TraceQueryStart/End", func() {
			It("creates a low-cardinality span named after the SQL keyword", func() {
				rows, err := pool.Query(intCtx, "SELECT 1")
				Expect(err).NotTo(HaveOccurred())
				rows.Close()
				intSpan.End()

				s := findSpanByName(exporter.GetSpans(), "SELECT")
				Expect(s).NotTo(BeNil())
				pid := findAttr(s.Attributes, "db.postgresql.pid")
				Expect(pid).NotTo(BeNil())
				Expect(pid.Value.AsInt64()).To(BeNumerically(">", 0))
			})

			It("uses -- name: comment as span name", func() {
				rows, err := pool.Query(intCtx, "-- name: HelloWorld\nSELECT 1")
				Expect(err).NotTo(HaveOccurred())
				rows.Close()
				intSpan.End()

				Expect(findSpanByName(exporter.GetSpans(), "HelloWorld")).NotTo(BeNil())
			})

			It("db.query.text has comments stripped", func() {
				rows, err := pool.Query(intCtx, "-- name: Stripped\nSELECT 42")
				Expect(err).NotTo(HaveOccurred())
				rows.Close()
				intSpan.End()

				s := findSpanByName(exporter.GetSpans(), "Stripped")
				Expect(s).NotTo(BeNil())
				stmt := findAttr(s.Attributes, "db.query.text")
				Expect(stmt).NotTo(BeNil())
				Expect(stmt.Value.AsString()).NotTo(ContainSubstring("--"))
				Expect(stmt.Value.AsString()).To(ContainSubstring("SELECT 42"))
			})

			It("db.operation.name is set at query end", func() {
				rows, err := pool.Query(intCtx, "SELECT 1")
				Expect(err).NotTo(HaveOccurred())
				rows.Close()
				intSpan.End()

				s := findSpanByName(exporter.GetSpans(), "SELECT")
				Expect(s).NotTo(BeNil())
				op := findAttr(s.Attributes, "db.operation.name")
				Expect(op).NotTo(BeNil())
				Expect(op.Value.AsString()).To(Equal("SELECT"))
			})

			It("pgx.ErrNoRows does NOT set codes.Error on the span", func() {
				var val int
				err := pool.QueryRow(intCtx, "SELECT 1 WHERE 1=0").Scan(&val)
				Expect(errors.Is(err, pgx.ErrNoRows)).To(BeTrue())
				intSpan.End()

				for _, s := range exporter.GetSpans() {
					if findAttr(s.Attributes, "db.namespace") != nil {
						Expect(s.Status.Code).NotTo(Equal(codes.Error))
					}
				}
			})
		})

		Describe("TracePrepareStart/End", func() {
			It("creates a span with SpanKindClient and db.query.text", func() {
				conn, err := pool.Acquire(intCtx)
				Expect(err).NotTo(HaveOccurred())
				defer conn.Release()

				_, err = conn.Conn().Prepare(intCtx, "stmt1", "SELECT $1::int")
				Expect(err).NotTo(HaveOccurred())
				intSpan.End()

				s := findSpanByName(exporter.GetSpans(), "SELECT")
				Expect(s).NotTo(BeNil())
				Expect(s.SpanKind).To(Equal(trace.SpanKindClient))
				Expect(findAttr(s.Attributes, "db.query.text")).NotTo(BeNil())
			})
		})

		Describe("TraceCopyFromStart/End", func() {
			BeforeEach(func() {
				conn, err := pool.Acquire(intCtx)
				Expect(err).NotTo(HaveOccurred())
				defer conn.Release()
				_, _ = conn.Exec(intCtx, "CREATE TABLE IF NOT EXISTS pgxotel_copy_test (id int)")
				_, _ = conn.Exec(intCtx, "TRUNCATE pgxotel_copy_test")
				exporter.Reset()
			})

			AfterEach(func() {
				conn, err := pool.Acquire(intCtx)
				Expect(err).NotTo(HaveOccurred())
				defer conn.Release()
				_, _ = conn.Exec(intCtx, "DROP TABLE IF EXISTS pgxotel_copy_test")
			})

			It("creates a span named Copy with db.collection.name attribute", func() {
				_, err := pool.CopyFrom(
					intCtx,
					pgx.Identifier{"pgxotel_copy_test"},
					[]string{"id"},
					pgx.CopyFromRows([][]any{{1}, {2}, {3}}),
				)
				Expect(err).NotTo(HaveOccurred())
				intSpan.End()

				s := findSpanByName(exporter.GetSpans(), "Copy")
				Expect(s).NotTo(BeNil())
				tbl := findAttr(s.Attributes, "db.collection.name")
				Expect(tbl).NotTo(BeNil())
				Expect(tbl.Value.AsString()).To(ContainSubstring("pgxotel_copy_test"))
			})
		})

		Describe("TraceBatchStart/BatchQuery/BatchEnd", func() {
			It("creates a BatchStart parent span and per-SQL child spans", func() {
				batch := &pgx.Batch{}
				batch.Queue("SELECT 1")
				batch.Queue("SELECT 2")

				results := pool.SendBatch(intCtx, batch)
				_, err := results.Exec()
				Expect(err).NotTo(HaveOccurred())
				_, err = results.Exec()
				Expect(err).NotTo(HaveOccurred())
				Expect(results.Close()).To(Succeed())
				intSpan.End()

				spans := exporter.GetSpans()
				batchSpan := findSpanByName(spans, "BatchStart")
				Expect(batchSpan).NotTo(BeNil())

				var batchQueryCount int
				for i := range spans {
					if spans[i].Name == "SELECT" && spans[i].Parent.SpanID() == batchSpan.SpanContext.SpanID() {
						batchQueryCount++
					}
				}
				Expect(batchQueryCount).To(Equal(2))
			})
		})
	})
})
