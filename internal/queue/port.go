package queue

import "context"

// Publisher アプリケーション層が業務トランザクション内でイベントを発行するための公開インターフェース。
type Publisher interface {
	Publish(ctx context.Context, tx DBTX, in PublishInput) (string, error)
}

// Consumer アプリケーション層がイベント購読ハンドラーを登録するための公開インターフェース。
type Consumer interface {
	Subscribe(ctx context.Context, topic string, subscription string, handler MessageHandler) error
}

// コンパイル時に具象実装が公開インターフェースを満たしているか検証する。
var (
	_ Publisher = (*OutboxPublisher)(nil)
	_ Consumer  = (*Subscriber)(nil)
)
