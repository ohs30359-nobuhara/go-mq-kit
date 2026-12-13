package queue

import (
	"context"
	"database/sql"
	"time"
)

type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// MessageStore queue が永続化層（MySQL等）に要求するフェーズごとの操作インターフェース。
type MessageStore interface {
	// EnqueueMQMessage Phase 1: 業務トランザクション内で mq_messages に新規レコードを PENDING 状態で挿入する。
	EnqueueMQMessage(ctx context.Context, tx DBTX, msg *MQMessage) error

	// AcquireMQMessages Phase 2: PENDING かつ試行可能時刻を過ぎた行をロックし、PROCESSING 状態に更新して返す。
	AcquireMQMessages(ctx context.Context, claimID string, leaseDuration time.Duration, limit int) ([]*MQMessage, error)

	// CompleteMQMessage Phase 3: 送信完了を確定し、claim_id 一致時のみ PUBLISHED へ遷移させてリースを解放する。
	CompleteMQMessage(ctx context.Context, id string, claimID string, publishedAt time.Time) error

	// RetryMQMessage Phase 4a: 送信失敗時にリトライ待機（PENDING）へ戻し、試行回数と次回試行時刻を更新する。
	RetryMQMessage(ctx context.Context, id string, claimID string, nextAttemptAt time.Time, errMsg string) error

	// DeadLetterMQMessage Phase 4b: リトライ上限到達時に異常終端（DEAD）へ遷移させる。
	DeadLetterMQMessage(ctx context.Context, id string, claimID string, errMsg string) error

	// RecoverExpiredMQMessages Phase 5: PROCESSING のまま lease_until を過ぎた異常終了レコードを PENDING へ回収する。
	RecoverExpiredMQMessages(ctx context.Context, limit int) (int64, error)
}

// MessageHandler 受信したメッセージを処理するハンドラー関数型。
type MessageHandler func(ctx context.Context, msg Message) error

// BrokerProducer ブローカーへの送信契約。
type BrokerProducer interface {
	Publish(ctx context.Context, msg Message) error
	Close() error
}

// BrokerConsumer ブローカーからの購読および DLQ 退避契約。
type BrokerConsumer interface {
	Subscribe(ctx context.Context, topic, subscription string, handler MessageHandler) error
	SendToDLQ(ctx context.Context, msg Message, reason error) error
	Close() error
}

// RedriveFilter DEAD 状態から再送対象へ戻すレコードの抽出条件。
type RedriveFilter struct {
	IDs   []string // 特定のメッセージ ID 群のみ対象とする場合に指定（任意）
	Topic string   // 特定のトピックのみ対象とする場合に指定（任意）
	Limit int      // 一度にリドライブする上限件数（0 以下の場合はデフォルト値を使用）
}

// MaintenanceStore 運用保守（リドライブおよびパージ）のための永続化操作インターフェース。
type MaintenanceStore interface {
	// RedriveDeadMQMessages DEAD 状態のレコードを PENDING へ戻し、リトライカウンタをリセットする。
	RedriveDeadMQMessages(ctx context.Context, filter RedriveFilter) (int64, error)

	// PurgePublishedMQMessages 指定日時より前に送信完了（PUBLISHED）となったレコードを上限件数まで削除する。
	PurgePublishedMQMessages(ctx context.Context, publishedBefore time.Time, limit int) (int64, error)
}
