package pgxotel

import (
	"context"
	"os"
	"sync/atomic"
	"time"

	pgx "github.com/jackc/pgx/v5"
	pgxpool "github.com/jackc/pgx/v5/pgxpool"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	otel "go.opentelemetry.io/otel"
	attribute "go.opentelemetry.io/otel/attribute"
	metric "go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	metricdata "go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type fakePoolStat struct {
	idleConns           int32
	acquiredConns       int32
	maxConns            int32
	constructingConns   int32
	newConnsCount       int64
	emptyAcquireCount   int64
	canceledAcquire     int64
	maxLifetimeDestroys int64
	maxIdleDestroys     int64
	acquireDuration     time.Duration
}

func (f *fakePoolStat) IdleConns() int32               { return f.idleConns }
func (f *fakePoolStat) AcquiredConns() int32           { return f.acquiredConns }
func (f *fakePoolStat) MaxConns() int32                { return f.maxConns }
func (f *fakePoolStat) ConstructingConns() int32       { return f.constructingConns }
func (f *fakePoolStat) NewConnsCount() int64           { return f.newConnsCount }
func (f *fakePoolStat) EmptyAcquireCount() int64       { return f.emptyAcquireCount }
func (f *fakePoolStat) CanceledAcquireCount() int64    { return f.canceledAcquire }
func (f *fakePoolStat) MaxLifetimeDestroyCount() int64 { return f.maxLifetimeDestroys }
func (f *fakePoolStat) MaxIdleDestroyCount() int64     { return f.maxIdleDestroys }
func (f *fakePoolStat) AcquireDuration() time.Duration { return f.acquireDuration }

func int64SumValue(m *metricdata.Metrics) int64 {
	Expect(m).NotTo(BeNil())
	sum, ok := m.Data.(metricdata.Sum[int64])
	Expect(ok).To(BeTrue())
	Expect(sum.DataPoints).To(HaveLen(1))
	return sum.DataPoints[0].Value
}

func float64SumValue(m *metricdata.Metrics) float64 {
	Expect(m).NotTo(BeNil())
	sum, ok := m.Data.(metricdata.Sum[float64])
	Expect(ok).To(BeTrue())
	Expect(sum.DataPoints).To(HaveLen(1))
	return sum.DataPoints[0].Value
}

var _ = Describe("RegisterPool", func() {
	var (
		reader *sdkmetric.ManualReader
		mp     *sdkmetric.MeterProvider
	)

	BeforeEach(func() {
		reader = sdkmetric.NewManualReader()
		mp = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		otel.SetMeterProvider(mp)
	})

	AfterEach(func() {
		Expect(mp.Shutdown(context.Background())).To(Succeed())
	})

	It("returns an error when pool is nil", func() {
		reg, err := RegisterPool(nil)
		Expect(err).To(HaveOccurred())
		Expect(reg).To(BeNil())
	})

	It("emits standard and extended metrics from a single Stat() snapshot and stops on Unregister", func() {
		var statCalls atomic.Int64
		stat := &fakePoolStat{
			idleConns:           3,
			acquiredConns:       2,
			maxConns:            10,
			constructingConns:   1,
			newConnsCount:       12,
			emptyAcquireCount:   4,
			canceledAcquire:     1,
			maxLifetimeDestroys: 2,
			maxIdleDestroys:     5,
			acquireDuration:     1500 * time.Millisecond,
		}
		connCfg, err := pgx.ParseConfig("postgres://user@localhost:5432/orders")
		Expect(err).NotTo(HaveOccurred())

		reg, err := registerPool(
			func() poolStatSnapshot {
				statCalls.Add(1)
				return stat
			},
			connCfg,
			WithPoolMeterProvider(mp),
			WithPoolScopeName("pool-scope"),
			WithPoolMeterOptions(metric.WithInstrumentationVersion("1.0.0"), nil),
			WithPoolAttributes(attribute.String("env", "test")),
			nil,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(reg).NotTo(BeNil())

		rm := collectMetrics(reader)
		Expect(statCalls.Load()).To(Equal(int64(1)))

		// Standard db.client.connection.count (idle + used)
		sm, connCount := findScopeMetric(rm, "db.client.connection.count")
		Expect(connCount).NotTo(BeNil())
		Expect(sm.Scope.Name).To(Equal("pool-scope"))
		Expect(sm.Scope.Version).To(Equal("1.0.0"))
		Expect(connCount.Unit).To(Equal("{connection}"))

		countSum := connCount.Data.(metricdata.Sum[int64])
		Expect(countSum.DataPoints).To(HaveLen(2))
		stateVals := map[string]int64{}
		for _, dp := range countSum.DataPoints {
			state, ok := attrVal(dp.Attributes, "db.client.connection.state")
			Expect(ok).To(BeTrue())
			stateVals[state.AsString()] = dp.Value

			v, ok := attrVal(dp.Attributes, "db.system.name")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("postgresql"))

			v, ok = attrVal(dp.Attributes, "db.namespace")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("orders"))

			v, ok = attrVal(dp.Attributes, "db.client.connection.pool.name")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("orders"))

			v, ok = attrVal(dp.Attributes, "env")
			Expect(ok).To(BeTrue())
			Expect(v.AsString()).To(Equal("test"))
		}
		Expect(stateVals).To(Equal(map[string]int64{"idle": 3, "used": 2}))

		// Standard db.client.connection.max
		Expect(int64SumValue(findMetric(rm, "db.client.connection.max"))).To(Equal(int64(10)))

		// All 7 extended pgx.pool.* metrics
		Expect(int64SumValue(findMetric(rm, "pgx.pool.constructing_connections"))).To(Equal(int64(1)))
		Expect(int64SumValue(findMetric(rm, "pgx.pool.new_connections"))).To(Equal(int64(12)))
		Expect(int64SumValue(findMetric(rm, "pgx.pool.empty_acquires"))).To(Equal(int64(4)))
		Expect(int64SumValue(findMetric(rm, "pgx.pool.canceled_acquires"))).To(Equal(int64(1)))
		Expect(int64SumValue(findMetric(rm, "pgx.pool.max_lifetime_destroys"))).To(Equal(int64(2)))
		Expect(int64SumValue(findMetric(rm, "pgx.pool.max_idle_destroys"))).To(Equal(int64(5)))
		Expect(float64SumValue(findMetric(rm, "pgx.pool.acquire_duration"))).To(BeNumerically("~", 1.5, 1e-6))

		// Unregister stops collection
		Expect(reg.Unregister()).To(Succeed())
		_ = collectMetrics(reader)
		Expect(statCalls.Load()).To(Equal(int64(1)))
	})

	It("emits only standard OTel metrics when WithPoolExtendedMetrics(false)", func() {
		stat := &fakePoolStat{idleConns: 1, acquiredConns: 1, maxConns: 5}
		connCfg, err := pgx.ParseConfig("postgres://user@localhost:5432/orders")
		Expect(err).NotTo(HaveOccurred())

		reg, err := registerPool(
			func() poolStatSnapshot { return stat },
			connCfg,
			WithPoolExtendedMetrics(false),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(reg.Unregister()).To(Succeed()) }()

		rm := collectMetrics(reader)
		Expect(findMetric(rm, "db.client.connection.count")).NotTo(BeNil())
		Expect(findMetric(rm, "db.client.connection.max")).NotTo(BeNil())
		Expect(findMetric(rm, "pgx.pool.constructing_connections")).To(BeNil())
		Expect(findMetric(rm, "pgx.pool.new_connections")).To(BeNil())
		Expect(findMetric(rm, "pgx.pool.empty_acquires")).To(BeNil())
		Expect(findMetric(rm, "pgx.pool.canceled_acquires")).To(BeNil())
		Expect(findMetric(rm, "pgx.pool.max_lifetime_destroys")).To(BeNil())
		Expect(findMetric(rm, "pgx.pool.max_idle_destroys")).To(BeNil())
		Expect(findMetric(rm, "pgx.pool.acquire_duration")).To(BeNil())
	})

	It("handles empty database name fallbacks and WithPoolName override", func() {
		stat := &fakePoolStat{maxConns: 4}

		// Explicit WithPoolName
		reg1, err := registerPool(
			func() poolStatSnapshot { return stat },
			&pgx.ConnConfig{},
			WithPoolName("primary-pool"),
			WithPoolExtendedMetrics(false),
		)
		Expect(err).NotTo(HaveOccurred())
		rm1 := collectMetrics(reader)
		dp1 := findMetric(rm1, "db.client.connection.max").Data.(metricdata.Sum[int64]).DataPoints[0]
		_, hasNS := attrVal(dp1.Attributes, "db.namespace")
		Expect(hasNS).To(BeFalse())
		v, ok := attrVal(dp1.Attributes, "db.client.connection.pool.name")
		Expect(ok).To(BeTrue())
		Expect(v.AsString()).To(Equal("primary-pool"))
		Expect(reg1.Unregister()).To(Succeed())

		// Fallback to host:port
		Expect(resolvePoolName(newPoolConfig(), &pgx.ConnConfig{
			Config: pgx.ConnConfig{}.Config,
		})).To(Equal("default"))

		cfgHostPort, err := pgx.ParseConfig("postgres://user@db.internal:5433")
		Expect(err).NotTo(HaveOccurred())
		Expect(resolvePoolName(newPoolConfig(), cfgHostPort)).To(Equal("db.internal:5433"))
	})

	It("collects live metrics from a real pgxpool.Pool when PGX_DATABASE_URL is set", func() {
		dsn := os.Getenv("PGX_DATABASE_URL")
		if dsn == "" {
			Skip("PGX_DATABASE_URL not set; skipping live pool metrics integration test")
		}
		pool, err := pgxpool.New(context.Background(), dsn)
		Expect(err).NotTo(HaveOccurred())
		defer pool.Close()

		reg, err := RegisterPool(pool, WithPoolMeterProvider(mp))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(reg.Unregister()).To(Succeed()) }()

		Expect(pool.Ping(context.Background())).To(Succeed())

		rm := collectMetrics(reader)
		Expect(findMetric(rm, "db.client.connection.count")).NotTo(BeNil())
		Expect(findMetric(rm, "db.client.connection.max")).NotTo(BeNil())
		Expect(findMetric(rm, "pgx.pool.new_connections")).NotTo(BeNil())
	})
})
