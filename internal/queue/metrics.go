package queue

import "time"

// Metrics キュー基盤のメトリクス計測を外部から注入するためのインターフェース。
type Metrics interface {
	// RecordEnqueued Outbox テーブルへのイベント投入成功を記録する。
	RecordEnqueued(topic string)

	// RecordRelayed ブローカーへの転送完了と、イベント発生から送信完了までの経過時間（Outbox Lag）を記録する。
	RecordRelayed(topic string, lag time.Duration)

	// RecordRelayFailed ブローカーへの転送失敗を記録する（dead が true の場合は DEAD 状態へ遷移）。
	RecordRelayFailed(topic string, dead bool)

	// RecordRecovered リース期限切れにより PENDING へ回収された件数を記録する。
	RecordRecovered(count int64)

	// RecordConsumed コンシューマーの処理時間と成否（err == nil で成功）を記録する。
	RecordConsumed(topic string, subscription string, duration time.Duration, err error)

	// RecordSentToDLQ 購読側のリトライ上限到達による DLQ トピックへの退避を記録する。
	RecordSentToDLQ(topic string, subscription string)
}

// noopMetrics メトリクス未注入時に使用される何もしないデフォルト実装。
// ※ 未注入時に nil チェック不要で安全に動作する
type noopMetrics struct{}

func (noopMetrics) RecordEnqueued(string)                               {}
func (noopMetrics) RecordRelayed(string, time.Duration)                 {}
func (noopMetrics) RecordRelayFailed(string, bool)                      {}
func (noopMetrics) RecordRecovered(int64)                               {}
func (noopMetrics) RecordConsumed(string, string, time.Duration, error) {}
func (noopMetrics) RecordSentToDLQ(string, string)                      {}
