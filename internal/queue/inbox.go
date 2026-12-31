package queue

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var ErrDuplicateMessage = errors.New("duplicate message")

// TxMessageHandler メッセージを処理するハンドラー関数型。
type TxMessageHandler func(ctx context.Context, tx DBTX, message *Message) error

// InboxStore Consumer側の処理済みメッセージを保持するストアのインターフェース。
// 実装時は (subscription, message_id) の一意制約で重複を検知し、
// 競合時は ErrDuplicateMessage を返すことを契約とする。
type InboxStore interface {
	RunInTx(ctx context.Context, fn func(tx DBTX) error) error
	MarkProcessed(ctx context.Context, tx DBTX, subscription, messageID string, processedAt time.Time) error
	PurgeProcessedMessages(ctx context.Context, processedBefore time.Time, limit int) error
}

// InboxProcessor InboxStore を利用してメッセージの重複処理を防ぐラッパー。
type InboxProcessor struct {
	store InboxStore
	now   func() time.Time
}

// NewInboxProcessor InboxProcessor を生成する
func NewInboxProcessor(store InboxStore) *InboxProcessor {
	return &InboxProcessor{
		store: store,
		now:   func() time.Time { return time.Now().UTC() },
	}
}

// Wrap メッセージハンドラーをトランザクション付きのハンドラーにラップする。
// 受信したメッセージを処理する前に、InboxStore に処理済みとしてマークする。
// もし既に処理済みの場合は ErrDuplicateMessage を返す。
// ハンドラー内でエラーが発生した場合は、トランザクションをロールバックし、
// メッセージは未処理のままとなる。
func (p *InboxProcessor) Wrap(subscription string, handler TxMessageHandler) MessageHandler {
	return func(ctx context.Context, message Message) error {
		err := p.store.RunInTx(ctx, func(tx DBTX) error {
			if err := p.store.MarkProcessed(ctx, tx, subscription, message.ID, p.now()); err != nil {
				return err
			}
			return handler(ctx, tx, &message)
		})
		// 重複メッセージの場合はエラーを返さずに処理済みとして扱う
		if err != nil {
			if errors.Is(err, ErrDuplicateMessage) {
				return nil
			}
			return fmt.Errorf("failed to process message: %w", err)
		}
		return nil
	}
}
