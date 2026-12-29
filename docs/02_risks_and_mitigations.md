# リスク分析と対策設計書 (Risks & Mitigations)

Transactional Outbox パターンおよび分散メッセージング基盤（MySQL + Apache Pulsar）を運用する上で発生しうる技術的リスクと、その対策の責務境界をまとめたドキュメントです。

本ドキュメントでは、**キュー基盤（本テンプレート）ですでに対策済みの項目** と、**利用する業務アプリケーション側で実装が必要な項目** を明確に分離しています。

---

## 1. リスクと対策の責務マトリクス

| 分類 | 発生しうるリスク | 責務 | 本構成での対策 | 実装箇所 / 参照 |
| :--- | :--- | :--- | :--- | :--- |
| **データ整合性** | 二重書き込み不整合（DBコミット済・MQ未送信、またはその逆） | **基盤で実装済み** | 業務テーブル更新と `mq_messages` 登録を同一ローカルトランザクションで実行する契約 | `OutboxPublisher.Publish()` |
| **データ整合性** | タイムゾーンずれによる遅延・即時誤送信 | **基盤で実装済み** | DDL（`DATETIME(6)`）・DSN（`parseTime=true&loc=UTC`）・アプリ時刻をすべて **UTC** で統一 | `ddl/create_message.sql`<br>`internal/mysql` |
| **並行制御** | 複数 Relay ワーカーによる同一メッセージの二重取得 | **基盤で実装済み** | `SELECT ... FOR UPDATE SKIP LOCKED` + バッチ単位の `claim_id` 付与 | `Driver.AcquireMQMessages()` |
| **可用性・障害復旧** | Relay ワーカーの異常終了（OOM Kill / Pod 強制停止） | **基盤で実装済み** | 有効期限（`lease_until`）付きロックと定期回収ループによる `PENDING` 復帰 | `Relay.runRecoveryLoop()`<br>`RecoverExpiredMQMessages()` |
| **可用性・障害復旧** | リース期限切れ後の遅延完了（Zombie Worker 問題） | **基盤で実装済み** | 更新条件に `WHERE status = 'PROCESSING' AND claim_id = ?` を必須化（CAS更新） | `CompleteMQMessage()`<br>`RetryMQMessage()` |
| **耐障害性** | 毒メッセージ（Poison Pill）による詰まり・無限ループ | **基盤で実装済み** | ジッター付き指数バックオフと、`DEAD` 遷移（送信側）・`-dlq` 転送（受信側）による隔離 | `Relay.dispatchOne()`<br>`Subscriber.wrapWithRetryAndDLQ()` |
| **DB パフォーマンス** | `mq_messages` テーブルの肥大化とパージ時のロック競合 | **基盤で実装済み** | 複合インデックス設計と、小分けバッチ（`LIMIT` 付き）＋スリープによる定期パージ | `Maintainer.RunPurgeLoop()`<br>`idx_status_published_at` |
| **配信保証・冪等性** | **At-Least-Once 配信に伴う重複受信** | **アプリ側で実装** | `message_id`（UUIDv7）を用いた重複排除、または業務テーブルの状態ガード | 各サービスの `MessageHandler` |
| **順序保証** | ネットワーク遅延やリトライによるイベント順序の逆転 | **アプリ側で実装** | `PartitionKey` の適切な指定 ＋ 受信側でのバージョン / 更新日時比較 | `PublishInput.PartitionKey`<br>各サービスの `MessageHandler` |

---

## 2. キュー基盤側ですでに対策済みの項目

以下のリスクは本テンプレートの `internal/queue`・`internal/mysql`・`internal/pulsar` で対策済みのため、**利用サービス側で追加の仕組みを作る必要はありません**。

### 2.1 二重書き込み不整合とタイムゾーンずれ

* 業務トランザクション（`*sqlx.Tx` / `*sql.Tx`）を `OutboxPublisher.Publish` に渡すだけで、業務データと Outbox レコードの原子性が担保されます。
* すべての時刻比較は UTC で統一されています。

### 2.2 複数ワーカーの競合と Zombie Worker 問題

* `Relay` を複数台並列で起動しても、`FOR UPDATE SKIP LOCKED` により同一レコードの奪い合いやロック待ちは発生しません。
* 異常終了したワーカーのロックは `RecoverExpiredMQMessages` が自動回収します。
* ハングから復帰した旧ワーカーが状態を上書きする事故は、`claim_id` による条件付き更新で防止されます。

```sql
UPDATE mq_messages
SET status = 'PUBLISHED', published_at = ?, updated_at = ?
WHERE id = ?
  AND status = 'PROCESSING'
  AND claim_id = ? -- 現在のリース保持者でなければ更新件数 0 となる
```

### 2.3 毒メッセージ（Poison Pill）の隔離とリトライストーム防止

* 送信側・受信側ともにジッター付き（±20%）指数バックオフを内蔵しているため、障害復旧直後のリトライ殺到を防ぎます。
* 試行上限に到達したメッセージは、送信側では `status = 'DEAD'`、受信側では `<topic>-dlq` トピックへ自動隔離され、後続の正常メッセージ処理をブロックしません。

### 2.4 DB テーブル肥大化とパージ時のロック競合

* `INDEX idx_status_published_at (status, published_at)` により、送信済みレコードの削除を高速化しています。
* `Maintainer.PurgeOnce` は `LIMIT 1000` 単位で削除し、バッチ間に `50ms` のスリープを挟むため、オンラインのトラフィックへの影響を最小化します。

---

## 3. 利用サービス（業務アプリ）側で実装すべき責務

キュー基盤は業務テーブルの構造や業務ルールの意味を知らないため、以下の 2 点は **利用するサービス側で必ず設計・実装** してください。

### 3.1 コンシューマー側の冪等性担保（重複受信への対策）【必須】

本基盤は「メッセージを1件も失わないこと」を最優先とする **At-Least-Once（最低1回配信）** モデルです。以下のケースでは、同じ `message_id` が複数回配信されます。

* Relay が Pulsar への `Publish` に成功した直後、MySQL の `CompleteMQMessage` 実行前にクラッシュし、リース回収後に再送された場合。
* Consumer が業務処理を完了した直後、Pulsar へ `Ack` を返す前にネットワークが切断され、再配信された場合。

そのため、Consumer 側の `MessageHandler` は **何度実行されても同じ結果になる（冪等である）** ように実装してください。

```mermaid
flowchart TD
    Recv["メッセージ受信 (msg.ID)"] --> BeginTx["業務DB: BEGIN TX"]
    BeginTx --> InsertIdem["processed_messages テーブルへ<br/>INSERT IGNORE (message_id)"]
    InsertIdem --> CheckRows{"挿入行数 == 1 ?"}
    CheckRows -->|"0 (重複受信)"| Rollback["ROLLBACK -> 即座に nil (Ack) を返す"]
    CheckRows -->|"1 (初回受信)"| BizUpdate["業務テーブル更新 (残高減算・ステータス変更等)"]
    BizUpdate --> Commit["COMMIT TX -> nil (Ack) を返す"]
```

* **実装パターン A（重複排除テーブル方式）:** 業務 DB 内に `processed_messages (message_id CHAR(36) PRIMARY KEY, processed_at DATETIME(6))` を用意し、業務テーブルの更新と **同一トランザクション** で `INSERT` する。一意制約違反（重複）の場合は処理をスキップして `nil` を返す。
* **実装パターン B（自然冪等・状態遷移ガード）:** `UPDATE orders SET status = 'PAID' WHERE id = ? AND status = 'UNPAID'` のように、現在のステータスを条件に含めて更新する。

### 3.2 順序保証のためのキー指定とバージョンガード

複数パーティションや複数ワーカーで並列処理を行うと、同一エンティティに対するイベント（例：`OrderCreated` → `OrderCancelled`）の到着順序が前後する可能性があります。

* **発行時:** 順序を揃えたい単位（`user_id` や `order_id` 等）を `PublishInput.PartitionKey` に指定してください。Pulsar 側で同一キーのメッセージが同一パーティションへルーティングされます。
* **受信時:** ペイロードに `version` や `occurred_at` を含め、受信側で「すでに新しいバージョンが反映済みであれば古いイベントを破棄する（Last-Write-Wins）」ガードを入れると、リトライによる順序逆転も安全に吸収できます。