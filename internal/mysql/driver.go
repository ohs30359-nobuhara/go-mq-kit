package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"go-mq-kit/internal/queue"
	"time"

	"github.com/jmoiron/sqlx"
)

// コンパイル時に queue.MessageStore インターフェースを満たしているか検証する。
var _ queue.MessageStore = (*Driver)(nil)

// ErrClaimLost リース期限切れ等により処理権（claim_id）を失った状態で更新を試みた場合に返されるエラー。
var ErrClaimLost = errors.New("mysql: message claim lost or invalid status")

// Driver MySQL を用いた queue.MessageStore の実装。
type Driver struct {
	db *sqlx.DB
}

// NewDriver Driver インスタンスを生成する。
func NewDriver(db *sqlx.DB) *Driver {
	return &Driver{db: db}
}

// mqMessageRow mq_messages テーブルの行マッピング用内部構造体。
type mqMessageRow struct {
	ID            string         `db:"id"`
	Topic         string         `db:"topic"`
	PartitionKey  sql.NullString `db:"partition_key"`
	Payload       []byte         `db:"payload"`
	Metadata      []byte         `db:"metadata"`
	Status        string         `db:"status"`
	ClaimID       sql.NullString `db:"claim_id"`
	LeaseUntil    sql.NullTime   `db:"lease_until"`
	Attempts      uint32         `db:"attempts"`
	NextAttemptAt time.Time      `db:"next_attempt_at"`
	LastError     sql.NullString `db:"last_error"`
	PublishedAt   sql.NullTime   `db:"published_at"`
	CreatedAt     time.Time      `db:"created_at"`
	UpdatedAt     time.Time      `db:"updated_at"`
}

// toDomain DBレコード構造体 mqMessageRow をドメインモデル queue.MQMessage へ変換する。
func (r *mqMessageRow) toDomain() (*queue.MQMessage, error) {
	m := &queue.MQMessage{
		Message: queue.Message{
			ID:        r.ID,
			Topic:     r.Topic,
			Payload:   r.Payload,
			CreatedAt: r.CreatedAt.UTC(),
		},
		Status:        queue.Status(r.Status),
		Attempts:      r.Attempts,
		NextAttemptAt: r.NextAttemptAt.UTC(),
		UpdatedAt:     r.UpdatedAt.UTC(),
	}

	if r.PartitionKey.Valid {
		m.PartitionKey = r.PartitionKey.String
	}
	if r.ClaimID.Valid {
		m.ClaimID = r.ClaimID.String
	}
	if r.LeaseUntil.Valid {
		t := r.LeaseUntil.Time.UTC()
		m.LeaseUntil = &t
	}
	if r.LastError.Valid {
		m.LastError = r.LastError.String
	}
	if r.PublishedAt.Valid {
		t := r.PublishedAt.Time.UTC()
		m.PublishedAt = &t
	}

	if len(r.Metadata) > 0 && string(r.Metadata) != "null" {
		m.Headers = make(map[string]string)
		if err := json.Unmarshal(r.Metadata, &m.Headers); err != nil {
			return nil, fmt.Errorf("unmarshal metadata for id %s: %w", r.ID, err)
		}
	}

	return m, nil
}

// EnqueueMQMessage Phase 1: 業務トランザクション内で mq_messages に新規レコードを PENDING 状態で挿入する。
func (d *Driver) EnqueueMQMessage(ctx context.Context, tx queue.DBTX, msg *queue.MQMessage) error {
	if tx == nil {
		tx = d.db
	}

	var metaBytes []byte
	if len(msg.Headers) > 0 {
		var err error
		metaBytes, err = json.Marshal(msg.Headers)
		if err != nil {
			return fmt.Errorf("marshal headers: %w", err)
		}
	}

	var partKey sql.NullString
	if msg.PartitionKey != "" {
		partKey = sql.NullString{String: msg.PartitionKey, Valid: true}
	}

	now := time.Now().UTC()
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = now
	}
	if msg.NextAttemptAt.IsZero() {
		msg.NextAttemptAt = msg.CreatedAt
	}
	if msg.Status == "" {
		msg.Status = queue.StatusPending
	}

	const query = `
INSERT INTO mq_messages (
	id, topic, partition_key, payload, metadata,
	status, attempts, next_attempt_at, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	_, err := tx.ExecContext(ctx, query,
		msg.ID,
		msg.Topic,
		partKey,
		msg.Payload,
		nullableJSON(metaBytes),
		string(msg.Status),
		msg.Attempts,
		msg.NextAttemptAt.UTC(),
		msg.CreatedAt.UTC(),
		now,
	)
	if err != nil {
		return fmt.Errorf("enqueue mq_messages: %w", err)
	}
	return nil
}

// AcquireMQMessages Phase 2: PENDING かつ試行可能時刻を過ぎた行を SKIP LOCKED で確保し、PROCESSING 状態に更新して返す。
func (d *Driver) AcquireMQMessages(ctx context.Context, claimID string, leaseDuration time.Duration, limit int) ([]*queue.MQMessage, error) {
	if limit <= 0 {
		return nil, nil
	}

	tx, err := d.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	now := time.Now().UTC()
	leaseUntil := now.Add(leaseDuration)

	// 1. 対象IDを SKIP LOCKED でロック取得する（他ワーカーがロック中の行はスキップ）。
	const selectIDsQuery = `
SELECT id
FROM mq_messages
WHERE status = ? AND next_attempt_at <= ?
ORDER BY next_attempt_at ASC, created_at ASC
LIMIT ?
FOR UPDATE SKIP LOCKED`

	var ids []string
	if err := tx.SelectContext(ctx, &ids, selectIDsQuery, string(queue.StatusPending), now, limit); err != nil {
		return nil, fmt.Errorf("select acquire candidates: %w", err)
	}
	if len(ids) == 0 {
		return nil, nil
	}

	// 2. 取得した ID 群を PROCESSING に更新し、claim_id と lease_until を付与する。
	updateQuery, updateArgs, err := sqlx.In(`
UPDATE mq_messages
SET status = ?,
    claim_id = ?,
    lease_until = ?,
    updated_at = ?
WHERE id IN (?)`,
		string(queue.StatusProcessing), claimID, leaseUntil, now, ids,
	)
	if err != nil {
		return nil, fmt.Errorf("build update query: %w", err)
	}
	if _, err := tx.ExecContext(ctx, tx.Rebind(updateQuery), updateArgs...); err != nil {
		return nil, fmt.Errorf("update acquired messages: %w", err)
	}

	// 3. 更新後の完全なレコードを取得する。
	fetchQuery, fetchArgs, err := sqlx.In(`
SELECT
	id, topic, partition_key, payload, metadata,
	status, claim_id, lease_until,
	attempts, next_attempt_at, last_error,
	published_at, created_at, updated_at
FROM mq_messages
WHERE id IN (?)
ORDER BY next_attempt_at ASC, created_at ASC`,
		ids,
	)
	if err != nil {
		return nil, fmt.Errorf("build fetch query: %w", err)
	}

	var rows []mqMessageRow
	if err := tx.SelectContext(ctx, &rows, tx.Rebind(fetchQuery), fetchArgs...); err != nil {
		return nil, fmt.Errorf("fetch acquired messages: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit acquire tx: %w", err)
	}

	result := make([]*queue.MQMessage, 0, len(rows))
	for i := range rows {
		m, err := rows[i].toDomain()
		if err != nil {
			return nil, err
		}
		result = append(result, m)
	}
	return result, nil
}

// CompleteMQMessage Phase 3: 送信完了を確定し、claim_id 一致時のみ PUBLISHED へ遷移させてリースを解放する。
func (d *Driver) CompleteMQMessage(ctx context.Context, id string, claimID string, publishedAt time.Time) error {
	const query = `
UPDATE mq_messages
SET status = ?,
    claim_id = NULL,
    lease_until = NULL,
    published_at = ?,
    updated_at = ?
WHERE id = ? AND claim_id = ? AND status = ?`

	now := time.Now().UTC()
	res, err := d.db.ExecContext(ctx, query,
		string(queue.StatusPublished),
		publishedAt.UTC(),
		now,
		id,
		claimID,
		string(queue.StatusProcessing),
	)
	if err != nil {
		return fmt.Errorf("complete mq_message: %w", err)
	}
	return checkRowsAffected(res)
}

// RetryMQMessage Phase 4a: 送信失敗時にリトライ待機（PENDING）へ戻し、試行回数と次回試行時刻を更新する。
func (d *Driver) RetryMQMessage(ctx context.Context, id string, claimID string, nextAttemptAt time.Time, errMsg string) error {
	const query = `
UPDATE mq_messages
SET status = ?,
    claim_id = NULL,
    lease_until = NULL,
    attempts = attempts + 1,
    next_attempt_at = ?,
    last_error = ?,
    updated_at = ?
WHERE id = ? AND claim_id = ? AND status = ?`

	now := time.Now().UTC()
	res, err := d.db.ExecContext(ctx, query,
		string(queue.StatusPending),
		nextAttemptAt.UTC(),
		truncateError(errMsg, 65000),
		now,
		id,
		claimID,
		string(queue.StatusProcessing),
	)
	if err != nil {
		return fmt.Errorf("retry mq_message: %w", err)
	}
	return checkRowsAffected(res)
}

// DeadLetterMQMessage Phase 4b: リトライ上限到達時に異常終端（DEAD）へ遷移させる。
func (d *Driver) DeadLetterMQMessage(ctx context.Context, id string, claimID string, errMsg string) error {
	const query = `
UPDATE mq_messages
SET status = ?,
    claim_id = NULL,
    lease_until = NULL,
    attempts = attempts + 1,
    last_error = ?,
    updated_at = ?
WHERE id = ? AND claim_id = ? AND status = ?`

	now := time.Now().UTC()
	res, err := d.db.ExecContext(ctx, query,
		string(queue.StatusDead),
		truncateError(errMsg, 65000),
		now,
		id,
		claimID,
		string(queue.StatusProcessing),
	)
	if err != nil {
		return fmt.Errorf("dead letter mq_message: %w", err)
	}
	return checkRowsAffected(res)
}

// RecoverExpiredMQMessages Phase 5: PROCESSING のまま lease_until を過ぎた異常終了レコードを PENDING へ回収する。
func (d *Driver) RecoverExpiredMQMessages(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}

	const query = `
UPDATE mq_messages
SET status = ?,
    claim_id = NULL,
    lease_until = NULL,
    last_error = COALESCE(NULLIF(last_error, ''), 'lease expired: worker crashed or timed out'),
    updated_at = ?
WHERE status = ? AND lease_until < ?
LIMIT ?`

	now := time.Now().UTC()
	res, err := d.db.ExecContext(ctx, query,
		string(queue.StatusPending),
		now,
		string(queue.StatusProcessing),
		now,
		limit,
	)
	if err != nil {
		return 0, fmt.Errorf("recover expired mq_messages: %w", err)
	}
	return res.RowsAffected()
}

// checkRowsAffected UPDATE 実行結果の更新行数を検証し、0件（claim_id 不一致や状態不整合）の場合は ErrClaimLost を返す。
func checkRowsAffected(res sql.Result) error {
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected: %w", err)
	}
	if affected == 0 {
		return ErrClaimLost
	}
	return nil
}

// nullableJSON 空のバイトスライスを SQL の NULL 値へ変換する。
func nullableJSON(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}

// truncateError TEXT カラムの上限バイト数を超えないようエラー文字列を切り詰める。
func truncateError(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return s[:maxBytes]
}
