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

// defaultSendTimeout Producer の同期送信タイムアウト時間。
const defaultSendTimeout = 10 * time.Second

// コンパイル時に queue.BrokerProducer を満たしているか検証する。
var _ queue.BrokerProducer = (*Driver)(nil)

// Publish queue.Message を指定トピックへ同期送信する。
func (d *Driver) Publish(ctx context.Context, msg queue.Message) error {
	if msg.Topic == "" {
		return errors.New("pulsar: message topic is required")
	}

	producer, err := d.getOrCreateProducer(msg.Topic)
	if err != nil {
		return err
	}

	props := make(map[string]string, len(msg.Headers)+1)
	maps.Copy(props, msg.Headers)
	if msg.ID != "" {
		props[headerMessageID] = msg.ID
	}

	pMsg := &pulsar.ProducerMessage{
		Payload:    msg.Payload,
		Key:        msg.PartitionKey,
		Properties: props,
	}
	if !msg.CreatedAt.IsZero() {
		pMsg.EventTime = msg.CreatedAt.UTC()
	}

	if _, err := producer.Send(ctx, pMsg); err != nil {
		return fmt.Errorf("pulsar send to %s: %w", msg.Topic, err)
	}
	return nil
}

// getOrCreateProducer 指定トピック用の pulsar.Producer をキャッシュから取得し、未生成の場合は排他制御下で新規作成する。
func (d *Driver) getOrCreateProducer(topic string) (pulsar.Producer, error) {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, ErrDriverClosed
	}
	if p, ok := d.producers[topic]; ok {
		d.mu.RUnlock()
		return p, nil
	}
	d.mu.RUnlock()

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return nil, ErrDriverClosed
	}
	if p, ok := d.producers[topic]; ok {
		return p, nil
	}

	p, err := d.client.CreateProducer(pulsar.ProducerOptions{
		Topic:       topic,
		SendTimeout: defaultSendTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("create pulsar producer for %s: %w", topic, err)
	}
	d.producers[topic] = p
	return p, nil
}
