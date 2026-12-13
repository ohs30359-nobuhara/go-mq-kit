# Go Transactional Outbox & Messaging Template (MySQL + Apache Pulsar)

MySQL と Apache Pulsar を用いた **Transactional Outbox パターン** による堅牢な非同期メッセージング基盤の Go テンプレートリポジトリです。

業務データの更新とイベント発行の原子性（At-Least-Once 配信）を保証し、リースロックによる分散ワーカー制御、指数バックオフリトライ、Dead Letter Queue (DLQ) 隔離、および Prometheus メトリクス計測を標準装備しています。

---

## 特徴

* **外部依存ゼロのコア層 (`internal/queue`):** ビジネスロジックとキュー制御のインターフェースを標準ライブラリのみで構築。将来的な DB や MQ ブローカーの差し替えが容易です。
* **分散ワーカー対応のリース管理:** `SELECT ... FOR UPDATE SKIP LOCKED` と `claim_id` / `lease_until` により、複数インスタンスの並列稼働と異常終了ワーカーの自動リカバリを実現します。
* **2段階の障害隔離:**
  * **送信側 (Relay):** 指数バックオフ（ジッター付き）リトライ後、上限到達で `DEAD` ステータスへ退避。
  * **受信側 (Subscriber):** インプロセスでの即時リトライ後、上限到達で `<topic>-dlq` トピックへ自動退避して元メッセージを `Ack` 完了。
* **運用保守ユーティリティ:** `DEAD` レコードの再送復帰（リドライブ）と、送信済み（`PUBLISHED`）レコードのバッチパージ機能を内蔵。

---

## ディレクトリ構成

```text
.
├── ddl/
│   └── create_message.sql         # mq_messages テーブル定義・インデックス
├── docs/
│   └── 01_architecture.md         # 状態遷移・シーケンス・障害復旧設計書
├── example/
│   ├── publisher/
│   │   └── main.go                # 業務Tx発行 ＋ Relayワーカー起動サンプル
│   └── subscriber/
│       └── main.go                # トピック購読 ＋ リトライ・DLQ制御サンプル
├── internal/
│   ├── metrics/
│   │   └── prometheus.go          # queue.Metrics の Prometheus 実装
│   ├── mysql/
│   │   ├── driver.go              # MessageStore 実装（Acquire / Complete / Retry / Recover）
│   │   └── maintenance.go         # MaintenanceStore 実装（Redrive / Purge）
│   ├── pulsar/
│   │   ├── driver.go              # Pulsar クライアントライフサイクル管理
│   │   ├── publisher.go           # BrokerProducer 実装（パーティションキー・ヘッダ付与）
│   │   └── subscriber.go          # BrokerConsumer 実装（購読・DLQ転送）
│   └── queue/
│       ├── adapter.go             # 永続化層・ブローカー層の抽象インターフェース
│       ├── maintenance.go         # Maintainer（リドライブ・定期パージサービス）
│       ├── message.go             # ドメインモデル・ステータス定義
│       ├── metrics.go             # メトリクス計測インターフェース（未注入時は Noop）
│       ├── port.go                # アプリケーション層向け公開インターフェース
│       ├── publisher.go           # OutboxPublisher（業務Tx内でのイベント登録）
│       ├── relay.go               # Relay（ポーリング転送・リース期限切れ回収ワーカー）
│       └── subscriber.go          # Subscriber（購読・指数バックオフ・DLQミドルウェア）
└── docker-compose.yml             # ローカル検証用 MySQL 8.0 + Pulsar standalone
```

---

## クイックスタート（ローカル動作確認）

### 前提条件
* Go 1.27 以上（標準ライブラリ `uuid` パッケージの UUIDv7 を使用）
* Docker / Docker Compose

### 1. インフラ起動（MySQL + Apache Pulsar）
初回起動時に `ddl/create_message.sql` が自動的に適用されます。

```bash
docker compose up -d --wait
```

### 2. Subscriber の起動（ターミナル 1）
```bash
go run ./example/subscriber
```

### 3. Publisher ＋ Relay ワーカーの起動（ターミナル 2）
起動と同時にサンプルイベント（`order.created`）が業務トランザクション内で `mq_messages` に登録され、Relay ワーカー経由で Pulsar へ転送されます。

```bash
go run ./example/publisher
```

### 4. メトリクスの確認
```bash
# Publisher / Relay 側
curl -s http://localhost:9091/metrics | grep example_pub_

# Subscriber 側
curl -s http://localhost:9092/metrics | grep example_sub_
```

---

## 新規プロジェクトへの導入手順

1. **リポジトリのクローンとモジュール名変更**
   ```bash
   git clone <this-repository-url> my-service
   cd my-service
   rm -rf .git && git init
   go mod edit -module github.com/your-org/my-service
   # ソースコード内の import パスを一括置換
   find . -name '*.go' -exec sed -i '' 's|your-org/mq_template|github.com/your-org/my-service|g' {} +
   ```
2. **データベースマイグレーションの適用**
   * 利用中のマイグレーションツール（`golang-migrate`, `goose`, `Atlas` 等）へ `ddl/create_message.sql` を組み込んでください。
   * **注意:** MySQL 接続 DSN には必ず `parseTime=true&loc=UTC` を付与してください（`DATETIME(6)` の時刻比較を UTC で統一するため）。

---

## 新しいトピック・イベントの追加方法

### 1. イベント構造体とトピック定数の定義
```go
const TopicOrderCreated = "persistent://public/default/order.created"

type OrderCreatedPayload struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}
```

### 2. Publisher 側（業務トランザクション内での発行）
既存の DB トランザクション（`*sqlx.Tx` または `*sql.Tx`）をそのまま `pub.Publish` に渡します。業務テーブルの更新と同一トランザクションでコミットされるため、二重書き込み問題が発生しません。

```go
tx, err := db.BeginTxx(ctx, nil)
if err != nil {
	return err
}
defer tx.Rollback()

// 1. 業務テーブルの更新
if _, err := tx.ExecContext(ctx, "INSERT INTO orders ..."); err != nil {
	return err
}

// 2. Outbox テーブルへのイベント登録（同一 tx を渡す）
_, err = publisher.Publish(ctx, tx, queue.PublishInput{
	Topic:        TopicOrderCreated,
	PartitionKey: order.UserID, // 同一ユーザー内の順序を保証する場合に指定
	Payload:      OrderCreatedPayload{OrderID: order.ID, UserID: order.UserID, Amount: order.Amount},
	Headers:      map[string]string{"x-trace-id": traceID},
})
if err != nil {
	return err
}

return tx.Commit()
```

### 3. Subscriber 側（ハンドラーの実装と購読開始）
ハンドラーは **冪等性（同じメッセージが2回届いても安全であること）** を担保して実装してください。一時的なエラー（DB 接続エラー等）を返すと自動リトライされ、リトライ上限を超過すると自動的に `persistent://public/default/order.created-dlq` へ退避されます。

```go
err := subscriber.Subscribe(ctx, TopicOrderCreated, "billing-service-sub", func(ctx context.Context, msg queue.Message) error {
	var payload OrderCreatedPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		return err
	}
	return billingService.ProcessOrder(ctx, msg.ID, payload)
})
```

---

## 運用保守（リドライブ・パージ）

### 定期パージ（`PUBLISHED` レコードの自動削除）
送信完了（`PUBLISHED`）となったレコードがテーブルを肥大化させないよう、バックグラウンドで `Maintainer.RunPurgeLoop` を起動します（デフォルト: 1時間ごとに、7日以上経過したレコードを 1,000 件単位でバッチ削除）。

```go
maintainer := queue.NewMaintainer(mysqlStore, queue.MaintainerConfig{
	PurgeInterval:  1 * time.Hour,
	Retention:      7 * 24 * time.Hour,
	PurgeBatchSize: 1000,
})
go maintainer.RunPurgeLoop(ctx)
```

### リドライブ（`DEAD` レコードの再送復帰）
ブローカー障害やバグ修正後、`DEAD` 状態になったレコードを再送対象（`PENDING`）へ戻す場合は `Maintainer.RedriveDead` を呼び出します。

```go
// 特定トピックの DEAD レコードを最大 500 件まで PENDING へ戻す
count, err := maintainer.RedriveDead(ctx, queue.RedriveFilter{
	Topic: TopicOrderCreated,
	Limit: 500,
})
```

---

## 監視メトリクス一覧（Prometheus）

`metrics.NewPrometheusCollector(reg, "<namespace>")` を注入すると、以下のメトリクスが公開されます。

| メトリクス名 | 種別 | ラベル | 説明・アラート推奨基準 |
| :--- | :--- | :--- | :--- |
| `<ns>_enqueued_total` | Counter | `topic` | Outbox テーブルへの新規イベント登録総数 |
| `<ns>_relayed_total` | Counter | `topic` | ブローカーへの転送完了総数 |
| `<ns>_relay_lag_seconds` | Histogram | `topic` | イベント作成からブローカー送信完了までの遅延秒数（Outbox Lag） |
| `<ns>_relay_errors_total` | Counter | `topic`, `outcome` (`retry`\|`dead`) | 転送失敗総数。**`outcome="dead"` の増加は要即時アラート** |
| `<ns>_lease_recovered_total` | Counter | なし | リース期限切れにより回収された件数（ワーカー強制終了の検知） |
| `<ns>_consumed_total` | Counter | `topic`, `subscription`, `result` (`success`\|`error`) | コンシューマーの処理試行総数 |
| `<ns>_consume_duration_seconds` | Histogram | `topic`, `subscription` | コンシューマーハンドラーの処理時間（秒） |
| `<ns>_dlq_sent_total` | Counter | `topic`, `subscription` | 購読側のリトライ上限到達による DLQ 退避総数。**増加時は要即時アラート** |
