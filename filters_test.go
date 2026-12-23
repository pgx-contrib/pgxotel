package pgxotel_test

import (
	"context"
	"errors"

	pgx "github.com/jackc/pgx/v5"
	pgconn "github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/pgx-contrib/pgxotel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	tracetest "go.opentelemetry.io/otel/sdk/trace/tracetest"
)

var _ = Describe("Filters", func() {
	var (
		exporter *tracetest.InMemoryExporter
		tp       *sdktrace.TracerProvider
	)

	BeforeEach(func() {
		exporter = tracetest.NewInMemoryExporter()
		tp = sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	})

	AfterEach(func() {
		Expect(tp.Shutdown(context.Background())).To(Succeed())
	})

	It("supports Accept and Ignore custom filters", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.Accept(func(_ context.Context, e pgxotel.Event) bool {
				return e.Message == "Query" || e.Message == "Prepare"
			}),
			pgxotel.Ignore(func(_ context.Context, e pgxotel.Event) bool {
				return e.Message == "Prepare"
			}),
		)

		ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")

		cCtx := qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
		qt.TraceConnectEnd(cCtx, pgx.TraceConnectEndData{})

		pCtx := qt.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{SQL: "SELECT 1"})
		qt.TracePrepareEnd(pCtx, nil, pgx.TracePrepareEndData{})

		qCtx := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

		// Parent span must remain open and untouched by filtered Trace*End calls.
		Expect(parentSpan.IsRecording()).To(BeTrue())
		Expect(exporter.GetSpans()).To(HaveLen(1))
		Expect(exporter.GetSpans()[0].Name).To(Equal("SELECT"))

		parentSpan.End()
	})

	It("supports AcceptEvent", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.AcceptEvent("Query", "BatchQuery"),
		)

		ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
		defer parentSpan.End()

		cCtx := qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
		qt.TraceConnectEnd(cCtx, pgx.TraceConnectEndData{})

		qCtx := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{})

		bCtx := qt.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{})
		qt.TraceBatchQuery(bCtx, nil, pgx.TraceBatchQueryData{SQL: "INSERT INTO t VALUES (1)"})
		qt.TraceBatchEnd(bCtx, nil, pgx.TraceBatchEndData{})

		spans := exporter.GetSpans()
		Expect(spans).To(HaveLen(2))
		Expect(spans[0].Name).To(Equal("SELECT"))
		Expect(spans[1].Name).To(Equal("INSERT"))
	})

	It("supports IgnoreEvent without ending parent spans", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.IgnoreEvent("Connect", "CopyFrom", "BatchStart"),
		)

		ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")

		cCtx := qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
		qt.TraceConnectEnd(cCtx, pgx.TraceConnectEndData{Err: errors.New("ignored connect err")})

		cfCtx := qt.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"users"}})
		qt.TraceCopyFromEnd(cfCtx, nil, pgx.TraceCopyFromEndData{CommandTag: pgconn.NewCommandTag("COPY 1")})

		bCtx := qt.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{})
		qt.TraceBatchEnd(bCtx, nil, pgx.TraceBatchEndData{})

		qCtx := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{})

		Expect(parentSpan.IsRecording()).To(BeTrue())
		Expect(exporter.GetSpans()).To(HaveLen(1))
		Expect(exporter.GetSpans()[0].Name).To(Equal("SELECT"))

		parentSpan.End()
	})

	It("supports IgnoreSQLContains without suppressing non-SQL events", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.IgnoreSQLContains("SELECT 1", "pg_stat"),
		)

		ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
		defer parentSpan.End()

		q1 := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		qt.TraceQueryEnd(q1, nil, pgx.TraceQueryEndData{})

		q2 := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT * FROM pg_stat_activity"})
		qt.TraceQueryEnd(q2, nil, pgx.TraceQueryEndData{})

		q3 := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT * FROM users"})
		qt.TraceQueryEnd(q3, nil, pgx.TraceQueryEndData{})

		qt.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "SELECT 1"})

		cCtx := qt.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
		qt.TraceConnectEnd(cCtx, pgx.TraceConnectEndData{})

		spans := exporter.GetSpans()
		Expect(spans).To(HaveLen(2))
		Expect(spans[0].Name).To(Equal("SELECT"))
		Expect(spans[1].Name).To(Equal("Connect"))
	})

	It("does not end an outer pgxotel span when a nested event is filtered", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.IgnoreEvent("Query"),
		)

		ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
		defer parentSpan.End()

		bCtx := qt.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{})
		qCtx := qt.TraceQueryStart(bCtx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{})

		// BatchStart span must still be open until TraceBatchEnd is called.
		Expect(exporter.GetSpans()).To(BeEmpty())

		qt.TraceBatchEnd(bCtx, nil, pgx.TraceBatchEndData{})
		Expect(exporter.GetSpans()).To(HaveLen(1))
		Expect(exporter.GetSpans()[0].Name).To(Equal("BatchStart"))
	})

	It("ignores empty patterns in IgnoreSQLContains", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.IgnoreSQLContains("", "pg_stat"),
		)

		ctx := context.Background()

		q1 := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT * FROM users"})
		qt.TraceQueryEnd(q1, nil, pgx.TraceQueryEndData{})

		q2 := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT * FROM pg_stat_activity"})
		qt.TraceQueryEnd(q2, nil, pgx.TraceQueryEndData{})

		spans := exporter.GetSpans()
		Expect(spans).To(HaveLen(1))
		Expect(spans[0].Name).To(Equal("SELECT"))
	})

	It("safely ignores nil filter functions", func() {
		qt := pgxotel.New(
			pgxotel.WithTracerProvider(tp),
			pgxotel.WithFilter(nil),
			pgxotel.Accept(nil),
			pgxotel.Ignore(nil),
			pgxotel.AcceptEvent("Query"),
		)

		ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
		defer parentSpan.End()

		qCtx := qt.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
		qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{})

		Expect(exporter.GetSpans()).To(HaveLen(1))
	})
})
