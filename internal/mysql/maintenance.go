package mysql

import (
	"context"
	"fmt"
	"go-mq-kit/internal/queue"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
)

// defaultRedriveLimit リドライブ処理のデフォルト上限件数。
const defaultRedriveLimit = 500

// コンパイル時に queue.MaintenanceStore を満たしているか検証する。
var _ queue.MaintenanceStore = (*Driver)(nil)

// RedriveDeadMQMessages DEAD 状態のレコードを PENDING へ戻し、試行回数とエラー情報をリセットする。
func (d *Driver) RedriveDeadMQMessages(ctx context.Context, filter queue.RedriveFilter) (int64, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultRedriveLimit
	}

	now := time.Now().UTC()
	conditions := []string{"status = ?"}
	args := []any{string(queue.StatusDead)}

	if filter.Topic != "" {
		conditions = append(conditions, "topic = ?")
		args = append(args, filter.Topic)
	}
	if len(filter.IDs) > 0 {
		conditions = append(conditions, "id IN (?)")
		args = append(args, filter.IDs)
	}

	rawQuery := fmt.Sprintf(`
UPDATE mq_messages
SET status = ?,
    claim_id = NULL,
    lease_until = NULL,
    attempts = 0,
    next_attempt_at = ?,
    last_error = NULL,
    updated_at = ?
WHERE %s
ORDER BY updated_at ASC
LIMIT ?`, strings.Join(conditions, " AND "))

	fullArgs := make([]any, 0, len(args)+4)
	fullArgs = append(fullArgs, string(queue.StatusPending), now, now)
	fullArgs = append(fullArgs, args...)
	fullArgs = append(fullArgs, limit)

	query, expandedArgs, err := sqlx.In(rawQuery, fullArgs...)
	if err != nil {
		return 0, fmt.Errorf("build redrive query: %w", err)
	}

	res, err := d.db.ExecContext(ctx, d.db.Rebind(query), expandedArgs...)
	if err != nil {
		return 0, fmt.Errorf("redrive dead mq_messages: %w", err)
	}
	return res.RowsAffected()
}

// PurgePublishedMQMessages published_at が基準日時より古い PUBLISHED レコードを上限件数まで物理削除する。
func (d *Driver) PurgePublishedMQMessages(ctx context.Context, publishedBefore time.Time, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}

	const query = `
DELETE FROM mq_messages
WHERE status = ? AND published_at < ?
ORDER BY published_at ASC
LIMIT ?`

	res, err := d.db.ExecContext(ctx, query,
		string(queue.StatusPublished),
		publishedBefore.UTC(),
		limit,
	)
	if err != nil {
		return 0, fmt.Errorf("purge published mq_messages: %w", err)
	}
	return res.RowsAffected()
}
