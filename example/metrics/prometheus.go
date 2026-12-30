package metrics

import (
	"go-mq-kit/internal/queue"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// コンパイル時に queue.Metrics インターフェースを満たしているか検証する。
var _ queue.Metrics = (*PrometheusCollector)(nil)

// PrometheusCollector Prometheus クライアントを用いた queue.Metrics の実装。
type PrometheusCollector struct {
	enqueuedTotal   *prometheus.CounterVec
	relayedTotal    *prometheus.CounterVec
	relayLagSeconds *prometheus.HistogramVec
	relayErrors     *prometheus.CounterVec
	leaseRecovered  prometheus.Counter
	consumedTotal   *prometheus.CounterVec
	consumeDuration *prometheus.HistogramVec
	dlqSentTotal    *prometheus.CounterVec
}

// NewPrometheusCollector メトリクス定義を初期化し、指定された prometheus.Registerer に登録する。
func NewPrometheusCollector(reg prometheus.Registerer, namespace string) (*PrometheusCollector, error) {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	if namespace == "" {
		namespace = "mq"
	}

	c := &PrometheusCollector{
		enqueuedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "enqueued_total",
			Help:      "Total number of messages enqueued into the outbox store.",
		}, []string{"topic"}),

		relayedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "relayed_total",
			Help:      "Total number of messages successfully published to the broker.",
		}, []string{"topic"}),

		relayLagSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "relay_lag_seconds",
			Help:      "Latency from message creation to broker publish completion in seconds.",
			Buckets:   []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"topic"}),

		relayErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "relay_errors_total",
			Help:      "Total number of broker publish failures by outcome (retry or dead).",
		}, []string{"topic", "outcome"}),

		leaseRecovered: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "lease_recovered_total",
			Help:      "Total number of expired processing messages recovered to pending.",
		}),

		consumedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "consumed_total",
			Help:      "Total number of message consumption attempts by result (success or error).",
		}, []string{"topic", "subscription", "result"}),

		consumeDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "consume_duration_seconds",
			Help:      "Duration of consumer handler execution in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"topic", "subscription"}),

		dlqSentTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dlq_sent_total",
			Help:      "Total number of messages routed to the dead-letter queue.",
		}, []string{"topic", "subscription"}),
	}

	collectors := []prometheus.Collector{
		c.enqueuedTotal,
		c.relayedTotal,
		c.relayLagSeconds,
		c.relayErrors,
		c.leaseRecovered,
		c.consumedTotal,
		c.consumeDuration,
		c.dlqSentTotal,
	}
	for _, col := range collectors {
		if err := reg.Register(col); err != nil {
			return nil, err
		}
	}

	return c, nil
}

// RecordEnqueued Outbox テーブルへのイベント投入成功をカウントする。
func (c *PrometheusCollector) RecordEnqueued(topic string) {
	c.enqueuedTotal.WithLabelValues(topic).Inc()
}

// RecordRelayed ブローカーへの転送完了数と端点遅延（Outbox Lag）を記録する。
func (c *PrometheusCollector) RecordRelayed(topic string, lag time.Duration) {
	c.relayedTotal.WithLabelValues(topic).Inc()
	c.relayLagSeconds.WithLabelValues(topic).Observe(lag.Seconds())
}

// RecordRelayFailed ブローカーへの転送失敗を retry または dead ラベル付きでカウントする。
func (c *PrometheusCollector) RecordRelayFailed(topic string, dead bool) {
	outcome := "retry"
	if dead {
		outcome = "dead"
	}
	c.relayErrors.WithLabelValues(topic, outcome).Inc()
}

// RecordRecovered リース期限切れ回収件数を加算する。
func (c *PrometheusCollector) RecordRecovered(count int64) {
	if count > 0 {
		c.leaseRecovered.Add(float64(count))
	}
}

// RecordConsumed コンシューマーの処理結果と実行時間を記録する。
func (c *PrometheusCollector) RecordConsumed(topic string, subscription string, duration time.Duration, err error) {
	result := "success"
	if err != nil {
		result = "error"
	}
	c.consumedTotal.WithLabelValues(topic, subscription, result).Inc()
	c.consumeDuration.WithLabelValues(topic, subscription).Observe(duration.Seconds())
}

// RecordSentToDLQ DLQ へ退避したメッセージ数をカウントする。
func (c *PrometheusCollector) RecordSentToDLQ(topic string, subscription string) {
	c.dlqSentTotal.WithLabelValues(topic, subscription).Inc()
}
