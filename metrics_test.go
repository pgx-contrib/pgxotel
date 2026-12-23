package pgxotel

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	pgx "github.com/jackc/pgx/v5"
	pgconn "github.com/jackc/pgx/v5/pgconn"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	otel "go.opentelemetry.io/otel"
	attribute "go.opentelemetry.io/otel/attribute"
	metric "go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	metricdata "go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	tracetest "go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type customMetricErr struct {
	msg string
}

func (e *customMetricErr) Error() string { return e.msg }

func collectMetrics(reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	var rm metricdata.ResourceMetrics
	Expect(reader.Collect(context.Background(), &rm)).To(Succeed())
	return rm
}

func findMetric(rm metricdata.ResourceMetrics, name string) *metricdata.Metrics {
	for i := range rm.ScopeMetrics {
		for j := range rm.ScopeMetrics[i].Metrics {
			if rm.ScopeMetrics[i].Metrics[j].Name == name {
				return &rm.ScopeMetrics[i].Metrics[j]
			}
		}
	}
	return nil
}

func findScopeMetric(rm metricdata.ResourceMetrics, name string) (*metricdata.ScopeMetrics, *metricdata.Metrics) {
	for i := range rm.ScopeMetrics {
		for j := range rm.ScopeMetrics[i].Metrics {
			if rm.ScopeMetrics[i].Metrics[j].Name == name {
				return &rm.ScopeMetrics[i], &rm.ScopeMetrics[i].Metrics[j]
			}
		}
	}
	return nil, nil
}

func attrVal(set attribute.Set, key string) (attribute.Value, bool) {
	return set.Value(attribute.Key(key))
}

var _ = Describe("QueryTracer metrics", func() {
	var (
		spanExporter *tracetest.InMemoryExporter
		tp           *sdktrace.TracerProvider
		reader       *sdkmetric.ManualReader
		mp           *sdkmetric.MeterProvider
	)

	BeforeEach(func() {
		spanExporter = tracetest.NewInMemoryExporter()
		tp = sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
		otel.SetTracerProvider(tp)

		reader = sdkmetric.NewManualReader()
		mp = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		otel.SetMeterProvider(mp)
	})

	AfterEach(func() {
		Expect(mp.Shutdown(context.Background())).To(Succeed())
		Expect(tp.Shutdown(context.Background())).To(Succeed())
	})

	Describe("Query, CopyFrom, and Batch recording", func() {
		It("records db.client.operation.duration for Query with named query", func() {
			qt := New(WithScopeName("metrics-test"), WithMeterProvider(mp))

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{
				SQL: "-- name: GetCustomer\nSELECT * FROM customer WHERE id = $1",
			})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{
				CommandTag: pgconn.NewCommandTag("SELECT 1"),
			})

			sm, m := findScopeMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			Expect(sm.Scope.Name).To(Equal("metrics-test"))
			Expect(m.Unit).To(Equal("s"))

			hist, ok := m.Data.(metricdata.Histogram[float64])
			Expect(ok).To(BeTrue())
			Expect(hist.DataPoints).To(HaveLen(1))

			dp := hist.DataPoints[0]
			Expect(dp.Count).To(Equal(uint64(1)))
			Expect(dp.Bounds).To(Equal(defaultMetricBuckets))

			v, exists := attrVal(dp.Attributes, "db.system.name")
			Expect(exists).To(BeTrue())
			Expect(v.AsString()).To(Equal("postgresql"))

			v, exists = attrVal(dp.Attributes, "db.operation.name")
			Expect(exists).To(BeTrue())
			Expect(v.AsString()).To(Equal("GetCustomer"))

			_, hasErr := attrVal(dp.Attributes, "error.type")
			Expect(hasErr).To(BeFalse())
		})

		It("falls back to SQL keyword when WithQueryName is false", func() {
			qt := New(WithMeterProvider(mp), WithQueryName(false))

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{
				SQL: "-- name: GetCustomer\nSELECT * FROM customer",
			})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{
				CommandTag: pgconn.NewCommandTag("SELECT 1"),
			})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
			v, exists := attrVal(dp.Attributes, "db.operation.name")
			Expect(exists).To(BeTrue())
			Expect(v.AsString()).To(Equal("SELECT"))
		})

		It("falls back to CommandTag verb when SQL has no -- name: or leading keyword, else db.query", func() {
			qt := New(WithMeterProvider(mp))

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{
				SQL: "WITH cte AS (SELECT 1) SELECT * FROM cte",
			})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{
				CommandTag: pgconn.NewCommandTag("SELECT 1"),
			})

			ctx2 := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{
				SQL: "SHOW server_version",
			})
			qt.TraceQueryEnd(ctx2, nil, pgx.TraceQueryEndData{})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dps := m.Data.(metricdata.Histogram[float64]).DataPoints
			Expect(dps).To(HaveLen(2))

			ops := make([]string, 0, len(dps))
			for _, dp := range dps {
				v, ok := attrVal(dp.Attributes, "db.operation.name")
				Expect(ok).To(BeTrue())
				ops = append(ops, v.AsString())
			}
			Expect(ops).To(ConsistOf("SELECT", "db.query"))
		})

		It("records db.client.operation.duration for CopyFrom with db.collection.name", func() {
			qt := New(WithMeterProvider(mp))

			ctx := qt.TraceCopyFromStart(context.Background(), nil, pgx.TraceCopyFromStartData{
				TableName: pgx.Identifier{"public", "users"},
			})
			qt.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{
				CommandTag: pgconn.NewCommandTag("COPY 10"),
			})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]

			v, ok := attrVal(dp.Attributes, "db.operation.name")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("COPY"))

			v, ok = attrVal(dp.Attributes, "db.collection.name")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal(`"public"."users"`))
		})

		It("records db.client.operation.duration for Batch", func() {
			qt := New(WithMeterProvider(mp))

			ctx := qt.TraceBatchStart(context.Background(), nil, pgx.TraceBatchStartData{})
			qt.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{
				SQL:        "INSERT INTO t VALUES ($1)",
				CommandTag: pgconn.NewCommandTag("INSERT 0 1"),
			})
			qt.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dps := m.Data.(metricdata.Histogram[float64]).DataPoints
			Expect(dps).To(HaveLen(1))
			Expect(dps[0].Count).To(Equal(uint64(1)))

			v, ok := attrVal(dps[0].Attributes, "db.operation.name")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("BATCH"))
		})

		It("does not record duration metrics for Connect or Prepare", func() {
			qt := New(WithMeterProvider(mp))

			cCtx := qt.TraceConnectStart(context.Background(), pgx.TraceConnectStartData{})
			qt.TraceConnectEnd(cCtx, pgx.TraceConnectEndData{})

			pCtx := qt.TracePrepareStart(context.Background(), nil, pgx.TracePrepareStartData{SQL: "SELECT 1"})
			qt.TracePrepareEnd(pCtx, nil, pgx.TracePrepareEndData{})

			Expect(findMetric(collectMetrics(reader), "db.client.operation.duration")).To(BeNil())
		})
	})

	Describe("connection info and bucket options", func() {
		It("includes db.namespace, server.address, server.port when WithConnectionInfo is true and omits when false", func() {
			connCfg, err := pgx.ParseConfig("postgres://user@db.example.com:5433/mydb")
			Expect(err).NotTo(HaveOccurred())

			qtOn := New(WithConnectionInfo(true))
			attrsOn := qtOn.metricBaseAttrs(qtOn.cfg(), connCfg)
			Expect(findAttr(attrsOn, "db.system.name").Value.AsString()).To(Equal("postgresql"))
			Expect(findAttr(attrsOn, "db.namespace").Value.AsString()).To(Equal("mydb"))
			Expect(findAttr(attrsOn, "server.address").Value.AsString()).To(Equal("db.example.com"))
			Expect(findAttr(attrsOn, "server.port").Value.AsInt64()).To(Equal(int64(5433)))

			qtOff := New(WithConnectionInfo(false))
			attrsOff := qtOff.metricBaseAttrs(qtOff.cfg(), connCfg)
			Expect(findAttr(attrsOff, "db.system.name").Value.AsString()).To(Equal("postgresql"))
			Expect(findAttr(attrsOff, "db.namespace")).To(BeNil())
			Expect(findAttr(attrsOff, "server.address")).To(BeNil())
			Expect(findAttr(attrsOff, "server.port")).To(BeNil())
		})

		It("applies custom buckets via WithMetricBuckets and ignores nil/empty slices", func() {
			custom := []float64{0.01, 0.1, 1.0}
			qt := New(WithMeterProvider(mp), WithMetricBuckets(custom), WithMetricBuckets(nil), WithMetricBuckets([]float64{}))
			custom[0] = 999 // verify defensive clone

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
			Expect(dp.Bounds).To(Equal([]float64{0.01, 0.1, 1.0}))
		})

		It("passes WithMeterOptions to MeterProvider.Meter", func() {
			qt := New(
				WithMeterProvider(mp),
				WithScopeName("custom-meter-scope"),
				WithMeterOptions(metric.WithInstrumentationVersion("2.0.0"), nil),
			)

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

			sm, m := findScopeMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			Expect(sm.Scope.Name).To(Equal("custom-meter-scope"))
			Expect(sm.Scope.Version).To(Equal("2.0.0"))
		})
	})

	Describe("error attributes and ignored errors", func() {
		It("attaches error.type and db.response.status_code for *pgconn.PgError", func() {
			qt := New(WithMeterProvider(mp))
			pgErr := &pgconn.PgError{Code: "23505", Message: "duplicate key"}

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "INSERT INTO t VALUES (1)"})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: fmt.Errorf("exec: %w", pgErr)})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]

			v, ok := attrVal(dp.Attributes, "error.type")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("23505"))

			v, ok = attrVal(dp.Attributes, "db.response.status_code")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("23505"))
		})

		It("formats error.type for context sentinels and unwrapped custom errors without db.response.status_code", func() {
			qt := New(WithMeterProvider(mp))

			errs := []struct {
				err      error
				expected string
			}{
				{fmt.Errorf("query: %w", context.DeadlineExceeded), "context.DeadlineExceeded"},
				{fmt.Errorf("query: %w", context.Canceled), "context.Canceled"},
				{fmt.Errorf("query: %w", &customMetricErr{msg: "boom"}), "*pgxotel.customMetricErr"},
			}

			for _, tc := range errs {
				ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
				qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: tc.err})
			}

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dps := m.Data.(metricdata.Histogram[float64]).DataPoints
			Expect(dps).To(HaveLen(3))

			got := make([]string, 0, 3)
			for _, dp := range dps {
				v, ok := attrVal(dp.Attributes, "error.type")
				Expect(ok).To(BeTrue())
				got = append(got, v.AsString())

				_, hasStatus := attrVal(dp.Attributes, "db.response.status_code")
				Expect(hasStatus).To(BeFalse())
			}
			Expect(got).To(ConsistOf("context.DeadlineExceeded", "context.Canceled", "*pgxotel.customMetricErr"))
		})

		It("omits error attributes for default and custom ignored errors", func() {
			customIgnored := errors.New("custom-ignore")
			qt := New(WithMeterProvider(mp), WithIgnoreErrors(pgx.ErrNoRows, sql.ErrNoRows, customIgnored))

			for _, err := range []error{pgx.ErrNoRows, sql.ErrNoRows, fmt.Errorf("wrap: %w", customIgnored)} {
				ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
				qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: err})
			}

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dps := m.Data.(metricdata.Histogram[float64]).DataPoints
			Expect(dps).To(HaveLen(1))
			Expect(dps[0].Count).To(Equal(uint64(3)))

			_, hasErr := attrVal(dps[0].Attributes, "error.type")
			Expect(hasErr).To(BeFalse())
			_, hasStatus := attrVal(dps[0].Attributes, "db.response.status_code")
			Expect(hasStatus).To(BeFalse())
		})

		It("propagates first non-ignored TraceBatchQuery error to Batch metric when TraceBatchEndData.Err is nil", func() {
			qt := New(WithMeterProvider(mp))
			pgErr := &pgconn.PgError{Code: "23503", Message: "fk violation"}

			ctx := qt.TraceBatchStart(context.Background(), nil, pgx.TraceBatchStartData{})
			qt.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "SELECT 1", Err: pgx.ErrNoRows})
			qt.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "INSERT INTO t VALUES (1)", Err: pgErr})
			qt.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "INSERT INTO t VALUES (2)", Err: errors.New("later err")})
			qt.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{Err: nil})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]

			v, ok := attrVal(dp.Attributes, "error.type")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("23503"))
			v, ok = attrVal(dp.Attributes, "db.response.status_code")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("23503"))
		})
	})

	Describe("filters, WithMetrics(false), and dynamic MeterProvider", func() {
		It("suppresses both spans and metrics when filtered out", func() {
			qt := New(
				WithMeterProvider(mp),
				IgnoreEvent("CopyFrom", "BatchStart"),
				IgnoreSQLContains("SELECT 1"),
				WithFilter(func(_ context.Context, e Event) bool {
					return e.SQL != "SELECT 2"
				}),
			)

			qCtx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(qCtx, nil, pgx.TraceQueryEndData{})

			qCtx2 := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 2"})
			qt.TraceQueryEnd(qCtx2, nil, pgx.TraceQueryEndData{})

			cCtx := qt.TraceCopyFromStart(context.Background(), nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"t"}})
			qt.TraceCopyFromEnd(cCtx, nil, pgx.TraceCopyFromEndData{})

			bCtx := qt.TraceBatchStart(context.Background(), nil, pgx.TraceBatchStartData{})
			qt.TraceBatchEnd(bCtx, nil, pgx.TraceBatchEndData{})

			Expect(spanExporter.GetSpans()).To(BeEmpty())
			Expect(findMetric(collectMetrics(reader), "db.client.operation.duration")).To(BeNil())
		})

		It("disables query metrics when WithMetrics(false) while keeping tracing intact", func() {
			qt := New(WithMeterProvider(mp), WithMetrics(false))

			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("SELECT 1")})

			Expect(findSpanByName(spanExporter.GetSpans(), "SELECT")).NotTo(BeNil())
			Expect(findMetric(collectMetrics(reader), "db.client.operation.duration")).To(BeNil())
		})

		It("resolves otel.GetMeterProvider dynamically when WithMeterProvider is unset", func() {
			qt := New()

			// First query goes to global mp (reader)
			ctx := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			qt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

			m1 := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m1).NotTo(BeNil())
			Expect(m1.Data.(metricdata.Histogram[float64]).DataPoints[0].Count).To(Equal(uint64(1)))

			// Swap global MeterProvider dynamically
			reader2 := sdkmetric.NewManualReader()
			mp2 := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader2))
			defer func() { Expect(mp2.Shutdown(context.Background())).To(Succeed()) }()
			otel.SetMeterProvider(mp2)

			ctx2 := qt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "INSERT INTO t VALUES (1)"})
			qt.TraceQueryEnd(ctx2, nil, pgx.TraceQueryEndData{})

			m2 := findMetric(collectMetrics(reader2), "db.client.operation.duration")
			Expect(m2).NotTo(BeNil())
			Expect(m2.Data.(metricdata.Histogram[float64]).DataPoints[0].Count).To(Equal(uint64(1)))
		})

		It("supports zero-value QueryTracer for metrics", func() {
			zero := &QueryTracer{}

			ctx := zero.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
			zero.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

			m := findMetric(collectMetrics(reader), "db.client.operation.duration")
			Expect(m).NotTo(BeNil())
			Expect(m.Data.(metricdata.Histogram[float64]).DataPoints[0].Count).To(Equal(uint64(1)))
		})
	})
})
