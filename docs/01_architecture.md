# アーキテクチャ設計書 (Transactional Outbox & Messaging)

## 1. 背景と目的

分散システムにおいて、アプリケーションが **「RDB（MySQL）への業務データ更新」** と **「メッセージブローカー（Apache Pulsar）へのイベント発行」** を個別に実行すると、以下の **二重書き込み問題（Dual-Write Problem）** が発生します。

* DB へのコミット成功直後にプロセスがクラッシュし、イベントが発行されない（**データ欠損・不整合**）。
* イベント発行後に DB トランザクションがロールバックされ、存在しないデータのイベントが配信される（**幻影イベント**）。

本基盤では **Transactional Outbox パターン** を採用し、業務データと送信予定イベントを **同一の MySQL ローカルトランザクション** に書き込むことで、イベント発行の原子性と **At-Least-Once（最低1回）配信** を保証します。

---

## 2. システム全体構成とデータフロー

```mermaid
flowchart TB
    subgraph ProducerSvc["Producer Service (業務アプリケーション)"]
        BizLogic["Business Logic"]
        OutboxPub["OutboxPublisher.Publish()"]
        BizLogic -->|"(1) BEGIN TX -> INSERT/UPDATE 業務テーブル"| OutboxPub
    end

    MySQL[("MySQL<br/>(mq_messages テーブル)")]

    OutboxPub -->|"(2) INSERT (status=PENDING)<br/>(3) COMMIT TX"| MySQL

    subgraph RelayWorker["Relay Worker (複数台並列稼働可)"]
        RelayRun["Relay.Run()"]
    end

    MySQL -->|"(4) SELECT ... FOR UPDATE SKIP LOCKED<br/>(status=PENDING)"| RelayRun
    RelayRun -->|"(5) UPDATE status=PUBLISHED / PENDING / DEAD"| MySQL
    RelayRun -.->|"(7) RecoverExpiredMQMessages()<br/>(lease_until 期限切れ回収)"| MySQL

    subgraph Pulsar["Apache Pulsar"]
        MainTopic["Main Topic:<br/>persistent://public/default/&lt;event&gt;"]
        DLQTopic["DLQ Topic:<br/>persistent://public/default/&lt;event&gt;-dlq"]
    end

    RelayRun -->|"(6) BrokerProducer.Publish()"| MainTopic

    subgraph ConsumerSvc["Consumer Service (購読アプリケーション)"]
        Sub["Subscriber Middleware<br/>(指数バックオフ即時リトライ)"]
        Handler["MessageHandler"]
        Sub --> Handler
    end

    MainTopic -->|"(8) Subscribe"| Sub
    Sub -->|"成功時: Pulsar Ack"| MainTopic
    Sub -->|"リトライ上限超過時: SendToDLQ()<br/>-> 元メッセージ Ack"| DLQTopic
```

### 各コンポーネントの責務

| レイヤー / コンポーネント | パッケージ | 責務 |
| :--- | :--- | :--- |
| **OutboxPublisher** | `internal/queue` | 業務トランザクション（`DBTX`）を受け取り、ペイロード検証・UUIDv7 採番を行って `mq_messages` に `PENDING` で永続化する。 |
| **Relay** | `internal/queue` | `mq_messages` をポーリングして処理権（Lease）を獲得し、ブローカーへ転送する。並行して期限切れリースの回収を行う。 |
| **Subscriber** | `internal/queue` | ブローカーからの受信メッセージを業務ハンドラーへ渡し、失敗時のインプロセスリトライと `-dlq` トピックへの退避を制御する。 |
| **Maintainer** | `internal/queue` | `DEAD` レコードの再送復帰（リドライブ）および送信済み（`PUBLISHED`）レコードの定期バッチ削除（パージ）を担う。 |
| **MessageStore** | `internal/mysql` | MySQL に対する行ロック取得・状態遷移・期限切れ回収・パージの SQL 実装。 |
| **BrokerProducer / Consumer** | `internal/pulsar` | Apache Pulsar クライアントをラップし、パーティションキー・ヘッダ付与および DLQ 転送を実行する。 |

---

## 3. メッセージライフサイクルと状態遷移

`mq_messages` テーブルの `status` カラムは以下の 4 状態を遷移します。

```mermaid
stateDiagram-v2
    [*] --> PENDING : (0) 業務Txコミット (Enqueue)

    PENDING --> PROCESSING : (1) AcquireMQMessages<br/>(claim_id / lease_until 付与)

    PROCESSING --> PUBLISHED : (2) Publish 成功<br/>(CompleteMQMessage)
    PROCESSING --> PENDING : (3) Publish 失敗<br/>(指数バックオフ / next_attempt_at 更新)
    PROCESSING --> PENDING : (5) Lease 期限切れ回収<br/>(lease_until < NOW)
    PROCESSING --> DEAD : (4) 最大試行回数到達<br/>(MaxAttempts 超過)

    DEAD --> PENDING : (6) RedriveDead<br/>(運用コマンドによる再送復帰)

    PUBLISHED --> [*] : (7) Retention 経過後<br/>PurgePublished で物理削除
```

### 状態定義一覧

| ステータス | 意味 | 次の遷移先 |
| :--- | :--- | :--- |
| `PENDING` | 送信待機中（初回登録直後、リトライ待機中、またはリース回収後）。`next_attempt_at <= NOW()` となったものから取得対象になる。 | `PROCESSING` |
| `PROCESSING` | いずれかの Relay ワーカーが処理権（`claim_id`）を獲得し、ブローカーへ送信中の状態。有効期限は `lease_until` で管理される。 | `PUBLISHED` / `PENDING` / `DEAD` |
| `PUBLISHED` | ブローカーへの送信および状態確定が完了した終端状態。保持期間（`Retention`）経過後にパージ対象となる。 | 物理削除 |
| `DEAD` | 最大試行回数（`MaxAttempts`）に到達し、自動リトライを打ち切った異常終端状態。原因調査・修正後に `RedriveDead` で `PENDING` へ復帰可能。 | `PENDING` |

---

## 4. フェーズ別処理シーケンス

### Phase 1 〜 3: 正常系の登録から送信完了まで

1. **登録 (`EnqueueMQMessage`):** 業務トランザクション内で `status = 'PENDING'`、`attempts = 0`、`next_attempt_at = NOW(6)` としてレコードを挿入する。
2. **処理権獲得 (`AcquireMQMessages`):** Relay ワーカーがバッチ単位の `claim_id`（UUIDv7）を生成し、トランザクション内で以下を実行する。
   * `SELECT ... WHERE status = 'PENDING' AND next_attempt_at <= ? ORDER BY next_attempt_at, created_at LIMIT ? FOR UPDATE SKIP LOCKED`
   * 取得した行の `status = 'PROCESSING'`、`claim_id = ?`、`lease_until = NOW(6) + LeaseDuration` に更新してコミットする。
3. **送信と確定 (`Publish` & `CompleteMQMessage`):**
   * ブローカーへメッセージを送信する。
   * 成功後、`WHERE id = ? AND status = 'PROCESSING' AND claim_id = ?` を条件に `status = 'PUBLISHED'` へ更新する。`claim_id` を条件に含めることで、リース期限切れ後に別ワーカーが再取得していた場合の上書き事故を防止する。

### Phase 4: 送信失敗時のリトライと隔離

* ブローカー送信が失敗した場合、`attempts` をインクリメントする。
* `attempts < MaxAttempts` の場合は、ジッター付き指数バックオフ（$\text{base} \times 2^{\text{attempt}-1} \pm 20\%$）で算出した `next_attempt_at` を設定し、`status = 'PENDING'` へ戻す。
* `attempts >= MaxAttempts` に到達した場合は `status = 'DEAD'` へ遷移させ、アラート発報の対象とする。

### Phase 5: ワーカー異常終了時のリース回収

* OOM Kill や Pod の強制終了により `PROCESSING` のまま取り残されたレコードを救済するため、Relay 内のバックグラウンドループが定期的に `RecoverExpiredMQMessages` を実行する。
* `WHERE status = 'PROCESSING' AND lease_until < NOW(6)` に合致する行を `status = 'PENDING'`、`claim_id = NULL`、`lease_until = NULL` へ戻し、別ワーカーによる再処理を可能にする。

---

## 5. 設計上の原則（依存関係ルール）

本リポジトリは **依存性逆転の原則（DIP）** に基づき、パッケージ間の依存方向を厳格に制限しています。

* `internal/queue`（コア層）は **Go 標準ライブラリのみ** に依存し、`mysql`、`pulsar`、`prometheus` のパッケージを一切 import しません。
* `internal/mysql`、`internal/pulsar`、`internal/metrics`（インフラ層）が `internal/queue` のインターフェース（`MessageStore`、`BrokerProducer`、`BrokerConsumer`、`Metrics`）を実装します。
* これにより、DB やブローカーを起動しない高速なユニットテストが可能であり、将来的なミドルウェア移行時もビジネスロジック側への影響をゼロに抑えられます。

# 6. Consumer側の冪等性と責務分離

本基盤は **At-Least-Once（最低1回）配信** を保証します。  
そのため、以下のようなケースにおいては同一メッセージ（`Message.ID`）が Consumer へ複数回配信される可能性があります。

- Relay が Pulsar へ `Publish` 成功した直後にクラッシュし、リース期限切れ後に同一メッセージが再送された場合
- Consumer が業務処理または DB コミットを完了したあと、`Ack` 送信失敗やタイムアウトにより再配信された場合
- 障害復旧時のバッチ再投入・リドライブ（`RedriveDead` や DLQ 再投入）を実行した場合
- ブローカー側の一時的なネットワーク瞬断やコンシューマー再起動により、未確定オフセット／未 Ack 分が再送された場合

### 責務の境界

| 層 | 責務範囲 | やらないこと（非責務） |
| :--- | :--- | :--- |
| **本基盤（Outbox / Pulsar アダプタ）** | `Message.ID` の付与、送信優先（欠損防止）の At-Least-Once 配信、リース回収、DLQ 退避、オプショナルな Inbox ヘルパー（`queue/inbox.go`）提供 | Consumer 側の業務重複排除の強制、外部副作用（メール・決済・通知等）の冪等化 |
| **Consumer（利用側サービス）** | 業務トランザクションと整合した重複排除、外部 API 呼び出し時の冪等キー管理、DLQ 再投入時の再処理可否判断、`inbox_messages` の保持期間・パージ運用 | 基盤側のリース管理や `mq_messages` の直接操作 |

### 推奨される冪等性担保パターン

対象イベントの性質に合わせて、どちらか（または併用）を選択してください。

- **自然冪等性・ユニーク制約の活用**
  - 業務テーブル自体にユニーク制約（例: 注文ID・イベントID）を設けるか、状態遷移条件（例: `WHERE status = 'PENDING'`）付きで更新する。
  - 外部副作用が伴わない更新や、既存ドメインキーで一意性を表現できる場合に適している。
- **Transactional Inbox パターン**
  - 自然冪等性の担保が難しい場合や、複数テーブル更新をまとめてガードしたい場合は、業務 DB の更新と「処理済み `Message.ID` の記録（`inbox_messages`）」を **同一トランザクション内** で実行する。
  - 重複検知キーは `(subscription, message_id)` とし、実装側は新規記録成功時に処理を続行、既存行ヒット時は `queue.ErrDuplicateMessage` を返す。`InboxProcessor` 側ではこれを正常終了として扱い、ブローカーへ `Ack` を返す。
  - MySQL を利用する Consumer 向けに、本リポジトリのオプショナルなヘルパー（`queue/inbox.go` および `InboxStore` 実装例）を用意している。

### `queue/inbox.go` の適用範囲と注意点

- **解決できること:** 同一メッセージの再配信による業務 DB への二重反映・二重起票を防ぐ。
- **外部副作用の注意:** DB トランザクションの外で行われる外部 API 呼び出し、メール送信、課金・通知などはロールバックされない。これらを伴う場合は、送信済みフラグや外部側の `Idempotency-Key` を別途設計し、TX コミット後に実行するか Outbox 経由で再送制御する。
- **保持期間とパージ:** `inbox_messages` をパージしたあとに古いメッセージが再投入（DLQ 再投入や手動リドライブ）されると重複検知できない。リドライブ猶予や再送ウィンドウ以上の保持期間を設定すること。

### 参考 DDL（MySQL）

```sql
CREATE TABLE inbox_messages (
    subscription VARCHAR(191) NOT NULL COMMENT 'コンシューマー購読識別子',
    message_id   VARCHAR(191) NOT NULL COMMENT 'メッセージ一意識別子',
    processed_at DATETIME(6)  NOT NULL COMMENT '処理記録時刻 (UTC)',
    PRIMARY KEY (subscription, message_id),
    KEY idx_inbox_processed_at (processed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
