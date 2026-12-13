package pulsar

import (
	"errors"
	"sync"

	"github.com/apache/pulsar-client-go/pulsar"
)

// メッセージプロパティの予約キーおよびデフォルト設定値。
const (
	headerMessageID    = "x-message-id"         // 冪等性検証用の一意メッセージID
	headerDLQReason    = "x-dlq-reason"         // DLQ 退避時の失敗エラー理由
	headerDLQOrigTopic = "x-dlq-original-topic" // DLQ 退避前の元トピック名
	headerDLQFailedAt  = "x-dlq-failed-at"      // DLQ 退避日時（UTC RFC3339Nano）
	defaultDLQSuffix   = "-dlq"                 // DLQ トピック名のデフォルトサフィックス
)

// Option Driver の動作設定を変更する関数型オプション。
type Option func(*Driver)

// WithDLQSuffix DLQ トピック名のサフィックスを変更する（デフォルト: "-dlq"）。
func WithDLQSuffix(suffix string) Option {
	return func(d *Driver) {
		if suffix != "" {
			d.dlqSuffix = suffix
		}
	}
}

// WithSubscriptionType サブスクライバーのサブスクリプションタイプを変更する（デフォルト: KeyShared）。
func WithSubscriptionType(subType pulsar.SubscriptionType) Option {
	return func(d *Driver) {
		d.subType = subType
	}
}

// Driver Apache Pulsar を用いた BrokerProducer および BrokerConsumer の実装。
type Driver struct {
	client    pulsar.Client
	dlqSuffix string
	subType   pulsar.SubscriptionType

	mu        sync.RWMutex
	producers map[string]pulsar.Producer
	consumers []pulsar.Consumer
	closed    bool
}

// NewDriver 既存の pulsar.Client をラップして Driver を生成する。
func NewDriver(client pulsar.Client, opts ...Option) *Driver {
	d := &Driver{
		client:    client,
		dlqSuffix: defaultDLQSuffix,
		subType:   pulsar.KeyShared,
		producers: make(map[string]pulsar.Producer),
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// Close キャッシュされた全 Producer と Consumer を安全にクローズする。
func (d *Driver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return nil
	}
	d.closed = true

	for topic, p := range d.producers {
		p.Close()
		delete(d.producers, topic)
	}
	for _, c := range d.consumers {
		c.Close()
	}
	d.consumers = nil

	return nil
}

// ErrDriverClosed クローズ済みの Driver に対して操作を行った場合に返されるエラー。
var ErrDriverClosed = errors.New("pulsar: driver is closed")
