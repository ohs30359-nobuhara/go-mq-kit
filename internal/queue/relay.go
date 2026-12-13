package queue

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"log/slog"
	"math"
	"sync"
	"time"
	"uuid"
)

// Relay デフォルト設定値。
const (
	defaultPollInterval     = 200 * time.Millisecond // ポーリング間隔
	defaultRecoveryInterval = 10 * time.Second       // リース期限切れ回収の実行間隔
	defaultBatchSize        = 100                    // 1回のポーリングで確保する最大件数
	defaultRecoveryLimit    = 500                    // 1回の回収処理で戻す最大件数
	defaultLeaseDuration    = 30 * time.Second       // 処理権（Lease）の有効期間
	defaultMaxAttempts      = 5                      // DEAD へ遷移するまでの最大試行回数
	defaultBaseBackoff      = 1 * time.Second        // 指数バックオフの初回待機時間
	defaultMaxBackoff       = 5 * time.Minute        // 指数バックオフの最大待機時間
)

// RelayConfig Relay ワーカーの動作パラメータ。
type RelayConfig struct {
	WorkerID         string        // ワーカー識別子（空文字の場合は起動時に自動生成する）
	PollInterval     time.Duration // DB ポーリング間隔
	RecoveryInterval time.Duration // リース期限切れ回収間隔
	BatchSize        int           // 1回の AcquireMQMessages で取得する上限件数
	RecoveryLimit    int           // 1回の RecoverExpiredMQMessages で回収する上限件数
	LeaseDuration    time.Duration // 取得メッセージのロック有効期間
	MaxAttempts      uint32        // リトライ上限回数（到達時に DEAD へ遷移）
	BaseBackoff      time.Duration // 指数バックオフの基準待機時間
	MaxBackoff       time.Duration // 指数バックオフの上限待機時間
	Logger           *slog.Logger  // 構造化ロガー（nil の場合は slog.Default() を使用）
	Metrics          Metrics       // メトリクス計測実装（nil の場合は計測を無効化）
}

// withDefaults 未設定（ゼロ値）のフィールドに安全なデフォルト値を補完する。
func (c RelayConfig) withDefaults() RelayConfig {
	if c.PollInterval <= 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.RecoveryInterval <= 0 {
		c.RecoveryInterval = defaultRecoveryInterval
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.RecoveryLimit <= 0 {
		c.RecoveryLimit = defaultRecoveryLimit
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = defaultLeaseDuration
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = defaultMaxAttempts
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = defaultBaseBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = defaultMaxBackoff
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = noopMetrics{}
	}
	return c
}

// Relay Outbox テーブルをポーリングし、MQ ブローカーへ非同期転送するバックグラウンドワーカー。
type Relay struct {
	store    MessageStore
	producer BrokerProducer
	cfg      RelayConfig
	workerID string
}

// NewRelay Relay ワーカーインスタンスを生成する。
func NewRelay(store MessageStore, producer BrokerProducer, cfg RelayConfig) *Relay {
	resolved := cfg.withDefaults()
	workerID := resolved.WorkerID
	if workerID == "" {
		workerID = uuid.NewV7().String()
	}

	return &Relay{
		store:    store,
		producer: producer,
		cfg:      resolved,
		workerID: workerID,
	}
}

// Run ポーリング送信ループとリース期限切れ回収ループを開始し、ctx がキャンセルされるまでブロックする。
func (r *Relay) Run(ctx context.Context) error {
	r.cfg.Logger.InfoContext(ctx, "starting outbox relay worker",
		slog.String("worker_id", r.workerID),
		slog.Duration("poll_interval", r.cfg.PollInterval),
		slog.Int("batch_size", r.cfg.BatchSize),
	)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		r.runPollLoop(ctx)
	}()

	go func() {
		defer wg.Done()
		r.runRecoveryLoop(ctx)
	}()

	wg.Wait()
	r.cfg.Logger.Info("outbox relay worker stopped", slog.String("worker_id", r.workerID))
	return nil
}

// runPollLoop 定期ポーリングおよびバッチ満杯時の即時連続取得によりメッセージを転送する。
func (r *Relay) runPollLoop(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		processed := r.processBatch(ctx)
		if processed >= r.cfg.BatchSize {
			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// runRecoveryLoop 処理中に異常終了したワーカーのリース期限切れレコードを定期的に PENDING へ回収する。
func (r *Relay) runRecoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.RecoveryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			recovered, err := r.store.RecoverExpiredMQMessages(ctx, r.cfg.RecoveryLimit)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				r.cfg.Logger.ErrorContext(ctx, "failed to recover expired mq messages",
					slog.String("worker_id", r.workerID),
					slog.Any("error", err),
				)
				continue
			}
			if recovered > 0 {
				r.cfg.Metrics.RecordRecovered(recovered)
				r.cfg.Logger.WarnContext(ctx, "recovered expired mq messages",
					slog.String("worker_id", r.workerID),
					slog.Int64("count", recovered),
				)
			}
		}
	}
}

// processBatch 1バッチ分の処理権を獲得し、各メッセージをブローカーへ送信して状態を確定させる。
func (r *Relay) processBatch(ctx context.Context) int {
	claimID := uuid.NewV7().String()

	msgs, err := r.store.AcquireMQMessages(ctx, claimID, r.cfg.LeaseDuration, r.cfg.BatchSize)
	if err != nil {
		if ctx.Err() != nil {
			return 0
		}
		r.cfg.Logger.ErrorContext(ctx, "failed to acquire mq messages",
			slog.String("worker_id", r.workerID),
			slog.Any("error", err),
		)
		return 0
	}

	for _, msg := range msgs {
		if ctx.Err() != nil {
			break
		}
		r.dispatchOne(ctx, claimID, msg)
	}
	return len(msgs)
}

// dispatchOne 単一メッセージをブローカーへ送信し、成否に応じて PUBLISHED / PENDING / DEAD へ状態遷移させる。
func (r *Relay) dispatchOne(ctx context.Context, claimID string, msg *MQMessage) {
	pubErr := r.producer.Publish(ctx, msg.Message)
	if pubErr == nil {
		now := time.Now().UTC()
		if err := r.store.CompleteMQMessage(ctx, msg.ID, claimID, now); err != nil {
			r.cfg.Logger.ErrorContext(ctx, "failed to complete mq message",
				slog.String("message_id", msg.ID),
				slog.String("claim_id", claimID),
				slog.Any("error", err),
			)
			return
		}
		r.cfg.Metrics.RecordRelayed(msg.Topic, now.Sub(msg.CreatedAt))
		return
	}

	nextAttempts := msg.Attempts + 1
	errMsg := pubErr.Error()

	if nextAttempts >= r.cfg.MaxAttempts {
		r.cfg.Logger.ErrorContext(ctx, "mq message reached max attempts, moving to DEAD",
			slog.String("message_id", msg.ID),
			slog.String("topic", msg.Topic),
			slog.Uint64("attempts", uint64(nextAttempts)),
			slog.Any("error", pubErr),
		)
		if err := r.store.DeadLetterMQMessage(ctx, msg.ID, claimID, errMsg); err != nil {
			r.cfg.Logger.ErrorContext(ctx, "failed to mark mq message as DEAD",
				slog.String("message_id", msg.ID),
				slog.Any("error", err),
			)
			return
		}
		r.cfg.Metrics.RecordRelayFailed(msg.Topic, true)
		return
	}

	backoff := calculateBackoff(nextAttempts, r.cfg.BaseBackoff, r.cfg.MaxBackoff)
	nextAttemptAt := time.Now().UTC().Add(backoff)

	r.cfg.Logger.WarnContext(ctx, "failed to publish mq message, scheduling retry",
		slog.String("message_id", msg.ID),
		slog.String("topic", msg.Topic),
		slog.Uint64("attempts", uint64(nextAttempts)),
		slog.Time("next_attempt_at", nextAttemptAt),
		slog.Any("error", pubErr),
	)

	if err := r.store.RetryMQMessage(ctx, msg.ID, claimID, nextAttemptAt, errMsg); err != nil {
		r.cfg.Logger.ErrorContext(ctx, "failed to schedule retry for mq message",
			slog.String("message_id", msg.ID),
			slog.Any("error", err),
		)
		return
	}
	r.cfg.Metrics.RecordRelayFailed(msg.Topic, false)
}

// calculateBackoff 試行回数に基づく指数バックオフに ±20% のジッターを加えた待機時間を算出する。
func calculateBackoff(attempt uint32, base time.Duration, max time.Duration) time.Duration {
	if attempt == 0 {
		attempt = 1
	}
	exp := math.Pow(2, float64(attempt-1))
	raw := float64(base) * exp
	if raw > float64(max) {
		raw = float64(max)
	}

	jitterFactor := 1.0 + (cryptoRandFloat64()*0.4 - 0.2)
	d := time.Duration(raw * jitterFactor)
	if d > max {
		return max
	}
	if d < 0 {
		return base
	}
	return d
}

// cryptoRandFloat64 0.0 以上 1.0 未満の暗号論的疑似乱数 float64 を返す。
func cryptoRandFloat64() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0.5
	}
	u := binary.LittleEndian.Uint64(b[:]) >> 11
	return float64(u) / (1 << 53)
}
