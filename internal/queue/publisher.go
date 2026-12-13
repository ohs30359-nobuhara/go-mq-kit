package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
	"uuid"
)

// PublishInput アプリケーション層からイベント発行時に渡す入力パラメータ。
type PublishInput struct {
	ID           string            // 任意の一意ID（空文字の場合は UUIDv7 を自動採番する）
	Topic        string            // 宛先トピック名（必須）
	PartitionKey string            // 順序保証・パーティション分散キー（任意）
	Payload      any               // JSON シリアライズ対象の構造体、または既にシリアライズ済みの []byte
	Headers      map[string]string // TraceID 等のメタデータ（任意）
	Delay        time.Duration     // 初回送信を遅延させる時間（0 の場合は即時送信対象）
}

// OutboxPublisher 業務トランザクション内で Outbox テーブルへイベントを書き込む送信クライアント。
type OutboxPublisher struct {
	store   MessageStore
	metrics Metrics
}

// NewOutboxPublisher OutboxPublisher インスタンスを生成する。
func NewOutboxPublisher(store MessageStore, metrics Metrics) *OutboxPublisher {
	if metrics == nil {
		metrics = noopMetrics{}
	}
	return &OutboxPublisher{
		store:   store,
		metrics: metrics,
	}
}

// Publish 業務トランザクション tx 内でメッセージを検証・シリアライズし、PENDING 状態で永続化する。
func (p *OutboxPublisher) Publish(ctx context.Context, tx DBTX, in PublishInput) (string, error) {
	if in.Topic == "" {
		return "", errors.New("queue: topic is required")
	}

	payloadBytes, err := serializePayload(in.Payload)
	if err != nil {
		return "", fmt.Errorf("queue: serialize payload: %w", err)
	}

	msgID := in.ID
	if msgID == "" {
		msgID = uuid.NewV7().String()
	}

	var headers map[string]string
	if len(in.Headers) > 0 {
		headers = make(map[string]string, len(in.Headers))
		maps.Copy(headers, in.Headers)
	}

	now := time.Now().UTC()
	nextAttempt := now
	if in.Delay > 0 {
		nextAttempt = now.Add(in.Delay)
	}

	msg := &MQMessage{
		Message: Message{
			ID:           msgID,
			Topic:        in.Topic,
			PartitionKey: in.PartitionKey,
			Payload:      payloadBytes,
			Headers:      headers,
			CreatedAt:    now,
		},
		Status:        StatusPending,
		Attempts:      0,
		NextAttemptAt: nextAttempt,
		UpdatedAt:     now,
	}

	if err := p.store.EnqueueMQMessage(ctx, tx, msg); err != nil {
		return "", fmt.Errorf("queue: enqueue message: %w", err)
	}
	p.metrics.RecordEnqueued(in.Topic)
	return msgID, nil
}

// serializePayload 任意のペイロード値をバイト列へ変換する（[]byte の場合はコピーしてそのまま返す）。
func serializePayload(v any) ([]byte, error) {
	if v == nil {
		return nil, errors.New("payload is nil")
	}
	if b, ok := v.([]byte); ok {
		if len(b) == 0 {
			return nil, errors.New("payload bytes are empty")
		}
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return b, nil
}
