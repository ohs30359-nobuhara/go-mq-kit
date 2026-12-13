package queue

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// 運用保守処理のデフォルト設定値。
const (
	defaultPurgeInterval  = 1 * time.Hour         // パージバッチの実行間隔
	defaultRetention      = 7 * 24 * time.Hour    // PUBLISHED レコードの保持期間（デフォルト7日）
	defaultPurgeBatchSize = 1000                  // 1回の DELETE クエリで削除する最大件数
	defaultPurgeBatchWait = 50 * time.Millisecond // 連続バッチ削除時の DB 負荷軽減スリープ時間
)

// MaintainerConfig Maintainer の定期パージ動作パラメータ。
type MaintainerConfig struct {
	PurgeInterval  time.Duration // パージの実行間隔
	Retention      time.Duration // PUBLISHED レコードを保持する期間
	PurgeBatchSize int           // 1クエリあたりの削除上限件数
	Logger         *slog.Logger  // 構造化ロガー（nil の場合は slog.Default() を使用）
}

// withDefaults 未設定フィールドにデフォルト値を補完する。
func (c MaintainerConfig) withDefaults() MaintainerConfig {
	if c.PurgeInterval <= 0 {
		c.PurgeInterval = defaultPurgeInterval
	}
	if c.Retention <= 0 {
		c.Retention = defaultRetention
	}
	if c.PurgeBatchSize <= 0 {
		c.PurgeBatchSize = defaultPurgeBatchSize
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Maintainer DEAD レコードのリドライブおよび古い PUBLISHED レコードの定期パージを担う運用サービス。
type Maintainer struct {
	store MaintenanceStore
	cfg   MaintainerConfig
}

// NewMaintainer Maintainer インスタンスを生成する。
func NewMaintainer(store MaintenanceStore, cfg MaintainerConfig) *Maintainer {
	return &Maintainer{
		store: store,
		cfg:   cfg.withDefaults(),
	}
}

// RedriveDead 指定条件に合致する DEAD レコードを PENDING へ戻し、復帰した件数を返す。
func (m *Maintainer) RedriveDead(ctx context.Context, filter RedriveFilter) (int64, error) {
	count, err := m.store.RedriveDeadMQMessages(ctx, filter)
	if err != nil {
		return 0, fmt.Errorf("queue: redrive dead messages: %w", err)
	}

	m.cfg.Logger.InfoContext(ctx, "redriven dead mq messages",
		slog.String("topic", filter.Topic),
		slog.Int("requested_ids", len(filter.IDs)),
		slog.Int64("redriven_count", count),
	)
	return count, nil
}

// PurgeOnce 保持期間を過ぎた PUBLISHED レコードを小分けバッチで全件削除し、合計削除件数を返す。
func (m *Maintainer) PurgeOnce(ctx context.Context) (int64, error) {
	cutoff := time.Now().UTC().Add(-m.cfg.Retention)
	var totalDeleted int64

	for {
		if err := ctx.Err(); err != nil {
			return totalDeleted, err
		}

		deleted, err := m.store.PurgePublishedMQMessages(ctx, cutoff, m.cfg.PurgeBatchSize)
		if err != nil {
			return totalDeleted, fmt.Errorf("queue: purge published messages: %w", err)
		}
		totalDeleted += deleted

		// 削除件数がバッチサイズ未満であれば対象レコードをすべて処理済みとみなす。
		if deleted < int64(m.cfg.PurgeBatchSize) {
			break
		}

		if err := sleepWithContext(ctx, defaultPurgeBatchWait); err != nil {
			return totalDeleted, err
		}
	}

	if totalDeleted > 0 {
		m.cfg.Logger.InfoContext(ctx, "purged old published mq messages",
			slog.Int64("deleted_count", totalDeleted),
			slog.Time("cutoff", cutoff),
		)
	}
	return totalDeleted, nil
}

// RunPurgeLoop 定期パージバッチを開始し、ctx がキャンセルされるまでブロックする。
func (m *Maintainer) RunPurgeLoop(ctx context.Context) error {
	m.cfg.Logger.InfoContext(ctx, "starting outbox purge loop",
		slog.Duration("interval", m.cfg.PurgeInterval),
		slog.Duration("retention", m.cfg.Retention),
	)

	ticker := time.NewTicker(m.cfg.PurgeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.cfg.Logger.Info("outbox purge loop stopped")
			return nil
		case <-ticker.C:
			if _, err := m.PurgeOnce(ctx); err != nil && ctx.Err() == nil {
				m.cfg.Logger.ErrorContext(ctx, "failed to purge published mq messages", slog.Any("error", err))
			}
		}
	}
}
