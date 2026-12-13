package queue

import "context"

// MessageHandler 独自のメッセージハンドラを定義するための型
type MessageHandler func(ctx context.Context) error

// BrolerProducer 送信処理専用のインターフェイス
type BrolerProducer interface {
	Publish(ctx context.Context, msg []byte) error
	Close() error
}

type BrokerConsumer interface {
	Subscribe(ctx context.Context, topic, subscription string, handler MessageHandler) error
	SendToDLQ(ctx context.Context, msg Message, reason error) error
	Close() error
}
