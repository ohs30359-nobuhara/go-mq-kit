package pulsar

import (
	"context"
	"errors"
	"fmt"
	"go-mq-kit/internal/queue"
	"maps"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

// コンパイル時に queue.BrokerConsumer を満たしているか検証する。
var _ queue.BrokerConsumer = (*Driver)(nil)

// Subscribe 指定トピックを購読し、ctx がキャンセルされるまでメッセージを受信して handler を実行する。
func (d *Driver) Subscribe(ctx context.Context, topic string, subscription string, handler queue.MessageHandler) error {
	if topic == "" || subscription == "" {
		return errors.New("pulsar: topic and subscription are required")
	}
	if handler == nil {
		return errors.New("pulsar: message handler is required")
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrDriverClosed
	}

	consumer, err := d.client.Subscribe(pulsar.ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscription,
		Type:             d.subType,
	})
	if err != nil {
		d.mu.Unlock()
		return fmt.Errorf("pulsar subscribe %s (%s): %w", topic, subscription, err)
	}
	d.consumers = append(d.consumers, consumer)
	d.mu.Unlock()

	for {
		rawMsg, err := consumer.Receive(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("pulsar receive from %s: %w", topic, err)
		}

		qMsg := toQueueMessage(topic, rawMsg)
		if err := handler(ctx, qMsg); err != nil {
			consumer.Nack(rawMsg)
			continue
		}

		if err := consumer.Ack(rawMsg); err != nil {
			return fmt.Errorf("pulsar ack message %s: %w", qMsg.ID, err)
		}
	}
}

// SendToDLQ 処理に失敗したメッセージをエラー理由ヘッダ付きで DLQ トピックへ退避する。
func (d *Driver) SendToDLQ(ctx context.Context, msg queue.Message, reason error) error {
	if msg.Topic == "" {
		return errors.New("pulsar: original topic is required for DLQ")
	}

	dlqHeaders := make(map[string]string, len(msg.Headers)+3)
	maps.Copy(dlqHeaders, msg.Headers)

	errMsg := "unknown error"
	if reason != nil {
		errMsg = reason.Error()
	}
	dlqHeaders[headerDLQOrigTopic] = msg.Topic
	dlqHeaders[headerDLQReason] = errMsg
	dlqHeaders[headerDLQFailedAt] = time.Now().UTC().Format(time.RFC3339Nano)

	dlqMsg := queue.Message{
		ID:           msg.ID,
		Topic:        msg.Topic + d.dlqSuffix,
		PartitionKey: msg.PartitionKey,
		Payload:      msg.Payload,
		Headers:      dlqHeaders,
		CreatedAt:    msg.CreatedAt,
	}

	return d.Publish(ctx, dlqMsg)
}

// toQueueMessage Pulsar SDK の生メッセージ pulsar.Message をブローカー非依存の queue.Message へ変換する。
func toQueueMessage(topic string, raw pulsar.Message) queue.Message {
	rawProps := raw.Properties()
	headers := make(map[string]string, len(rawProps))
	maps.Copy(headers, rawProps)

	msgID := headers[headerMessageID]
	if msgID == "" && raw.ID() != nil {
		msgID = raw.ID().String()
	}

	createdAt := raw.EventTime().UTC()
	if createdAt.IsZero() {
		createdAt = raw.PublishTime().UTC()
	}

	return queue.Message{
		ID:           msgID,
		Topic:        topic,
		PartitionKey: raw.Key(),
		Payload:      raw.Payload(),
		Headers:      headers,
		CreatedAt:    createdAt,
	}
}
