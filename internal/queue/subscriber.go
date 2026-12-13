package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Subscriber デフォルト設定値。
const (
	defaultSubMaxRetries  = 3                      // DLQ 退避前にインプロセスでリトライする最大回数
	defaultSubBaseBackoff = 500 * time.Millisecond // リトライ時の初回待機時間
	defaultSubMaxBackoff  = 10 * time.Second       // リトライ時の最大待機時間
)

// SubscriberConfig Subscriber のリトライ・DLQ 制御パラメータ。
type SubscriberConfig struct {
	MaxRetries   uint32        // 最大リトライ回数（0 の場合はデフォルト値を使用、リトライ不要時は DisableRetry を指定）
	DisableRetry bool          // true の場合、初回失敗で即座に DLQ へ退避する
	BaseBackoff  time.Duration // 指数バックオフの基準待機時間
	MaxBackoff   time.Duration // 指数バックオフの上限待機時間
	Logger       *slog.Logger  // 構造化ロガー（nil の場合は slog.Default() を使用）
	Metrics      Metrics       // メトリクス計測実装（nil の場合は計測を無効化）
}

// withDefaults 未設定フィールドにデフォルト値を補完する。
func (c SubscriberConfig) withDefaults() SubscriberConfig {
	if !c.DisableRetry && c.MaxRetries == 0 {
		c.MaxRetries = defaultSubMaxRetries
	}
	if c.DisableRetry {
		c.MaxRetries = 0
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = defaultSubBaseBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = defaultSubMaxBackoff
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = noopMetrics{}
	}
	return c
}

// Subscriber ブローカーからのメッセージ購読、リトライ制御、DLQ 退避を担うミドルウェア。
type Subscriber struct {
	consumer BrokerConsumer
	cfg      SubscriberConfig
}

// NewSubscriber Subscriber インスタンスを生成する。
func NewSubscriber(consumer BrokerConsumer, cfg SubscriberConfig) *Subscriber {
	return &Subscriber{
		consumer: consumer,
		cfg:      cfg.withDefaults(),
	}
}

// Subscribe 指定トピックを購読し、リトライおよび DLQ 制御をラップした状態で handler を実行する。
func (s *Subscriber) Subscribe(ctx context.Context, topic string, subscription string, handler MessageHandler) error {
	if topic == "" || subscription == "" {
		return errors.New("queue: topic and subscription are required")
	}
	if handler == nil {
		return errors.New("queue: message handler is required")
	}

	s.cfg.Logger.InfoContext(ctx, "starting subscriber",
		slog.String("topic", topic),
		slog.String("subscription", subscription),
		slog.Uint64("max_retries", uint64(s.cfg.MaxRetries)),
	)

	wrapped := s.wrapWithRetryAndDLQ(subscription, handler)
	return s.consumer.Subscribe(ctx, topic, subscription, wrapped)
}

// wrapWithRetryAndDLQ 業務ハンドラーに指数バックオフリトライ、メトリクス計測、DLQ 隔離処理を付与する。
func (s *Subscriber) wrapWithRetryAndDLQ(subscription string, handler MessageHandler) MessageHandler {
	return func(ctx context.Context, msg Message) error {
		var lastErr error
		totalAttempts := s.cfg.MaxRetries + 1

		for attempt := uint32(1); attempt <= totalAttempts; attempt++ {
			if err := ctx.Err(); err != nil {
				return err
			}

			start := time.Now()
			lastErr = handler(ctx, msg)
			s.cfg.Metrics.RecordConsumed(msg.Topic, subscription, time.Since(start), lastErr)
			if lastErr == nil {
				return nil
			}

			if attempt == totalAttempts {
				break
			}

			backoff := calculateBackoff(attempt, s.cfg.BaseBackoff, s.cfg.MaxBackoff)
			s.cfg.Logger.WarnContext(ctx, "message handler failed, retrying",
				slog.String("message_id", msg.ID),
				slog.String("topic", msg.Topic),
				slog.String("subscription", subscription),
				slog.Uint64("attempt", uint64(attempt)),
				slog.Uint64("max_attempts", uint64(totalAttempts)),
				slog.Duration("backoff", backoff),
				slog.Any("error", lastErr),
			)

			if err := sleepWithContext(ctx, backoff); err != nil {
				return err
			}
		}

		s.cfg.Logger.ErrorContext(ctx, "message handler exhausted retries, sending to DLQ",
			slog.String("message_id", msg.ID),
			slog.String("topic", msg.Topic),
			slog.String("subscription", subscription),
			slog.Uint64("attempts", uint64(totalAttempts)),
			slog.Any("error", lastErr),
		)

		if dlqErr := s.consumer.SendToDLQ(ctx, msg, lastErr); dlqErr != nil {
			return fmt.Errorf("queue: send to dlq failed (original error: %v): %w", lastErr, dlqErr)
		}
		s.cfg.Metrics.RecordSentToDLQ(msg.Topic, subscription)

		return nil
	}
}

// sleepWithContext コンテキストのキャンセルを検知しながら指定時間待機する。
func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
