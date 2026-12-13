# リスク分析と対策設計書 (Risks & Mitigations)

Transactional Outbox パターンおよび分散メッセージング基盤（MySQL + Apache Pulsar）を運用する上で発生しうる技術的リスクと、本テンプレートに組み込まれている対策の対応表です。

---

## 1. リスクと対策の全体マトリクス

| 分類 | 発生しうるリスク | 影響 | 本構成での対策 | 実装箇所 |
| :--- | :--- | :--- | :--- | :--- |
| **データ整合性** | 二重書き込み不整合（DBコミット済・MQ未送信、またはその逆） | イベント欠損・幻影イベントによるシステム間データ不整合 | 業務テーブル更新と `mq_messages` 登録を同一ローカルトランザクションで実行 | `OutboxPublisher.Publish()` |
| **データ整合性** | タイムゾーンずれによる遅延・即時誤送信 | DBサーバーとアプリサーバーのTZ差異による `next_attempt_at` 判定狂い | アプリ・DSN・DDL のすべてを **UTC (`DATETIME(6)`)** で厳格に統一 | `ddl/create_message.sql`<br>`internal/mysql` |
| **並行制御** | 複数 Relay ワーカーによる同一メッセージの二重取得 | 同じイベントの重複送信・行ロック競合によるスループット低下 | `SELECT ... FOR UPDATE SKIP LOCKED` + バッチ単位の `claim_id` 付与 | `Driver.AcquireMQMessages()` |
| **可用性・障害復旧** | Relay ワーカーの異常終了（OOM Kill / Pod 強制停止） | `PROCESSING` のまま永久に放置されメッセージがロストする | 有効期限（`lease_until`）付きロックと定期回収ループによる `PENDING` 復帰 | `Relay.runRecoveryLoop()`<br>`RecoverExpiredMQMessages()` |
| **可用性・障害復旧** | リース期限切れ後の遅延完了（Zombie Worker 問題） | 回収後に別ワーカーが処理中にもかかわらず、遅延した旧ワーカーが状態を上書きする | 更新条件に `WHERE status = 'PROCESSING' AND claim_id = ?` を必須化（CAS更新） | `CompleteMQMessage()`<br>`RetryMQMessage()` |
| **配信保証・冪等性** | **At-Least-Once 配信に伴う重複受信** | 決済の二重引き落としや在庫の二重減算などの業務バグ | UUIDv7 による一意な `message_id` 付与 ＋ **受信側での冪等性担保** | `OutboxPublisher` + 業務ハンドラー責務 |
| **順序保証** | ネットワーク遅延やリトライによるイベント順序の逆転 | 例：「注文キャンセル」が「注文作成」より先に処理される | `partition_key` による同一パーティションルーティング ＋ エンティティバージョン検証 | `PublishInput.PartitionKey` |
| **耐障害性** | 毒メッセージ（Poison Pill）によるコンシューマーの無限ループ詰まり | 1件の不正データやバグのせいで後続の正常メッセージがすべて滞留する | 送信側・受信側それぞれの指数バックオフ上限設定と `DEAD` / `-dlq` への隔離 | `Relay.dispatchOne()`<br>`Subscriber.wrapWithRetryAndDLQ()` |
| **DB パフォーマンス** | `mq_messages` テーブルの肥大化とインデックス劣化 | ポーリングクエリの遅延、ディスク枯渇、バキューム/パージ時のテーブルロック | 複合インデックス設計と、小分けバッチ（`LIMIT` 付き）による定期パージ処理 | `Maintainer.RunPurgeLoop()`<br>`idx_status_published_at` |

---

## 2. 主要リスクの詳細と実装上の防御策

### 2.1 重複配信（At-Least-Once）への対策【最重要】

本基盤は「メッセージを1件も失わないこと」を最優先とする **At-Least-Once（最低1回配信）** モデルを採用しています。以下のような正常・異常シナリオでは、同じ `message_id` を持つメッセージが Consumer に複数回配信されます。

* Relay が Pulsar への `Publish` に成功した直後、MySQL の `CompleteMQMessage` を実行する前にプロセスがクラッシュし、リース回収後に再送された場合。
* Consumer が業務処理を完了した直後、Pulsar へ `Ack` を返す前にネットワークが切断され、再配信された場合。

#### 対策：受信側（Consumer）における冪等性の実装
Consumer 側の `MessageHandler` は **必ず冪等（何度実行されても同じ結果になること）** に実装してください。

```mermaid
flowchart TD
    Recv["メッセージ受信 (msg.ID)"] --> BeginTx["業務DB: BEGIN TX"]
    BeginTx --> InsertIdem["processed_messages テーブルへ<br/>INSERT IGNORE (message_id)"]
    InsertIdem --> CheckRows{"挿入行数 == 1 ?"}
    CheckRows -->|"0 (重複受信)"| Rollback["ROLLBACK -> 即座に nil (Ack) を返す"]
    CheckRows -->|"1 (初回受信)"| BizUpdate["業務テーブル更新 (残高減算・ステータス変更等)"]
    BizUpdate --> Commit["COMMIT TX -> nil (Ack) を返す"]
```

* **実装パターン A（重複排除テーブル方式）:** 業務 DB 内に `processed_messages (message_id CHAR(36) PRIMARY KEY, processed_at DATETIME(6))` を用意し、業務テーブルの更新と**同一トランザクション**で `INSERT` する。一意制約違反（重複）の場合は処理をスキップして正常終了（`nil`）を返す。
* **実装パターン B（自然冪等・状態遷移ガード）:** `UPDATE orders SET status = 'PAID' WHERE id = ? AND status = 'UNPAID'` のように、現在のステータスを条件に含めて更新する。

---

### 2.2 Zombie Worker による状態上書き（スプリットブレイン）への対策

Relay ワーカーが GC 停止やネットワーク遅延で一時的にハングすると、処理完了前に `lease_until` を超過します。このとき別ワーカーが `RecoverExpiredMQMessages` で回収し、新しい `claim_id` で処理を開始した直後に、ハングから復帰した旧ワーカーが `CompleteMQMessage` を実行するリスクがあります。

#### 対策：楽観的ロック（`claim_id` による条件付き更新）
本テンプレートの MySQL ドライバでは、すべての状態確定クエリに `claim_id` の一致条件を強制しています。

```sql
UPDATE mq_messages
SET status = 'PUBLISHED', published_at = ?, updated_at = ?
WHERE id = ?
  AND status = 'PROCESSING'
  AND claim_id = ? -- 現在のリース保持者でなければ更新件数 0 となる
```

旧ワーカーの更新は `RowsAffected == 0` として検知・拒否されるため、新ワーカーの処理権や状態遷移が破壊されることはありません。

---

### 2.3 毒メッセージ（Poison Pill）とリトライストームへの対策

ペイロードの JSON 構文エラーや業務ロジックのバグなど、何度リトライしても必ず失敗するメッセージ（毒メッセージ）が存在すると、リトライの無限ループによってコンシューマーのスレッドや DB 負荷が枯渇します。

#### 対策：2段階の隔離メカニズムとジッター付きバックオフ
1. **ジッター付き指数バックオフ:** 障害復旧直後に全ワーカーが同時にリトライを殺到させる「サンダリングハード現象」を防ぐため、待機時間に **±20% のランダムな揺らぎ（Jitter）** を付与しています。
2. **送信側隔離 (`DEAD`):** ブローカーへの送信が `RelayConfig.MaxAttempts` 回連続で失敗すると `status = 'DEAD'` へ退避し、通常のポーリング対象から除外します。
3. **受信側隔離 (`-dlq` トピック):** ハンドラーが `SubscriberConfig.MaxRetries` 回連続でエラーを返すと、元のトピック名に `-dlq` を付与したデッドレタートピックへメッセージを転送した上で元メッセージを `Ack` し、後続の正常メッセージ処理をブロックしないようにします。

---

### 2.4 イベント順序の逆転リスクへの対策

複数のパーティションや複数のワーカーで並列処理を行うと、同一エンティティに対するイベント（例：`OrderCreated` → `OrderCancelled`）の到着順序が前後する可能性があります。

#### 対策：`PartitionKey` の指定とバージョン比較
* **発行時:** 順序を保ちたい単位（`user_id` や `order_id` 等）を `PublishInput.PartitionKey` に必ず指定してください。Pulsar 側で同一キーのメッセージが同一パーティションへルーティングされます。
* **受信時:** イベントペイロードに `version` や `occurred_at` を含め、受信側で「すでに新しいバージョンの状態が反映済みであれば古いイベントを破棄する（Last-Write-Wins）」ガードを入れることで、万が一のリトライによる順序逆転も安全に吸収できます。

---

### 2.5 DB テーブル肥大化とパージ時のロック競合リスク

送信完了した `PUBLISHED` レコードを放置するとテーブルサイズが肥大化し、B+Tree インデックスの効率低下やバックアップ時間の増大を招きます。一方で、深夜バッチ等で `DELETE FROM mq_messages WHERE status = 'PUBLISHED'` を一括実行すると、大量の行ロックと Undo ログ生成により本番トラフィックの Outbox 書き込みがタイムアウトします。

#### 対策：カバリングインデックス ＋ 小分けバッチ削除
* `INDEX idx_status_published_at (status, published_at)` により、削除対象行をインデックス順でピンポイントに特定します。
* `Maintainer.PurgeOnce` では `LIMIT 1000` 単位で削除し、バッチ間に `50ms` のスリープを挟むことで、オンラインの `INSERT` / `UPDATE` への影響を最小化します。