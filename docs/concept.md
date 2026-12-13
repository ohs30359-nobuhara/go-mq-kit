# 汎用MQ基盤テンプレート 設計コンセプト（Architecture & Design）

## 1. 目的とスコープ
本リポジトリは、非同期メッセージング基盤（Publisher / Subscriber）を迅速かつ安全に導入するための**汎用テンプレートリポジトリ**である。

* **アプリケーション開発者の責務:** 汎用クライアントに対して「トピック名」と「イベントハンドラー（またはペイロード）」を登録するのみ。
* **基盤（本テンプレート）の責務:** 
  * トランザクショナルOutboxパターンによる送信保証（二重書き込み問題の防止）
  * 指数バックオフリトライ、リース制御（排他ロック）、デッドレター隔離（DLQ / `DEAD`ステータス）
  * ブローカー・データストアの抽象化（将来的なミドルウェア差し替えへの対応）
  * 監視メトリクス収集および運用（障害調査・再送リドライブ・定期パージ）の標準化

---

## 2. アーキテクチャとパッケージ依存方針

外部ミドルウェア（Apache Pulsar / MySQL 等）への依存を局所化するため、**依存性逆転の原則（Dependency Inversion Principle）** に基づき以下のディレクトリ構成を採用する。

```text
.
├── ddl/
│   └── create_message.sql   # Outbox用テーブル定義 (mq_messages)
├── docs/
│   └── 01_architecture.md   # 本ドキュメント
├── go.mod
└── internal/
    ├── queue/               # 【コア層】外部ライブラリ非依存。インターフェース定義と共通制御ロジック
    │   ├── message.go       # ドメインモデル (Message, OutboxMessage, Status定義)
    │   ├── port.go          # 抽象インターフェース (MessageRepository, BrokerProducer, BrokerConsumer)
    │   ├── publisher.go     # アプリ向け送信API (業務Tx内でのOutbox保存)
    │   ├── relay.go         # Outboxリレーワーカー (DBポーリング -> MQ送信 -> 状態更新)
    │   └── consumer.go      # 受信ワーカー (リトライ制御・メトリクス・DLQ隔離のミドルウェア)
    ├── mysql/               # 【インフラ実装層: DB】queue.MessageRepository の MySQL 実装
    │   └── driver.go        # SKIP LOCKED を用いた Claim / 更新 / 回収 SQL
    └── pulsar/              # 【インフラ実装層: MQ】queue.BrokerProducer / BrokerConsumer の Pulsar 実装
        └── driver.go        # Apache Pulsar Go Client ラッパー
```

### 依存のルール
* `internal/queue` は Go 標準ライブラリのみに依存し、`mysql` や `pulsar` を **絶対に import しない**。
* `internal/mysql` と `internal/pulsar` が `internal/queue` のインターフェース（`port.go`）を実装する。
* Publisher のみ使用するサービス・Subscriber のみ使用するサービスの双方に対応できるよう、インターフェースとコンポーネントは送受信で分離する。

---

## 3. データフローと信頼性担保の仕組み

### 3.1 送信側（Publisher / Transactional Outbox）
業務データの更新と MQ へのイベント発行の原子性を担保するため、直接ブローカーへ送信せず MySQL の `mq_messages` テーブルを経由する。

```text
[業務ロジック] ──(同一Tx内でINSERT)──> [MySQL: mq_messages (PENDING)]
                                              │
                                 (ポーリング / SKIP LOCKED)
                                              ▼
[Pulsar Broker] <──(BrokerProducer)── [Relay Worker (PROCESSING)]
                                              │
                                   (成功: PUBLISHED / 失敗: リトライ or DEAD)
```

1. **保存 (`Publisher.Publish`):** 業務トランザクション（`*sql.Tx`）内で `mq_messages` に `PENDING` 状態で保存する。IDには時系列ソート可能な **UUIDv7** を採番し、冪等性キーとして伝播させる。
2. **処理権の取得 (`ClaimPending`):** 複数台の Relay ワーカーが並行稼働できるよう、`claim_id` と `lease_until`（有効期限）を用いて排他的にレコードを取得する。
3. **クラッシュリカバリ:** ワーカーが処理中に強制終了した場合でも、`status = 'PROCESSING' AND lease_until < NOW(6)` となったレコードは別ワーカーが自動的に再取得する。

### 3.2 受信側（Subscriber / Consumer Middleware）
ブローカー固有の仕様に依存せず一貫したエラーハンドリングを行うため、`queue/consumer.go` のミドルウェア層で共通制御を行う。

```text
[Pulsar Broker] ──(Subscribe)──> [Consumer Middleware] ──> [業務 Handler]
                                        │
                        (規定回数リトライ失敗時: SendToDLQ)
                                        ▼
                                 [<topic>-dlq]
```

* **毒メッセージ（Poison Pill）の隔離:** 規定回数リトライしても失敗するメッセージは通常キューから切り離し、エラー理由（`x-dlq-reason`）等をヘッダに付与して DLQ トピックへ退避させることで、後続メッセージの詰まり（Head-of-Line Blocking）を防ぐ。

---

## 4. データベース設計 (`mq_messages`)

### 4.1 ライフサイクル状態遷移 (`status`)

| ステータス | 意味 | 遷移条件（いつこの状態になるか） |
| :--- | :--- | :--- |
| **`PENDING`** | 送信待ち / リトライ待機中 | 1. 業務Tx内で新規 INSERT された直後（初期状態）<br>2. MQ送信に失敗し、最大試行回数未満のため次回リトライ時刻（`next_attempt_at`）をセットして戻された時 |
| **`PROCESSING`** | 送信処理中（ロック取得済） | Relay ワーカーが `ClaimPending` で処理権（`claim_id`, `lease_until`）を取得した時 |
| **`PUBLISHED`** | 送信完了（正常終端） | ブローカーへの `Publish` が成功し、`published_at` が記録された時 |
| **`DEAD`** | 自動送信停止（異常終端） | リトライ上限（`maxAttempts`）に到達した時。監視アラート発報対象となり、調査後に手動リドライブで `PENDING` へ戻す |

### 4.2 DDL (`ddl/create_message.sql`)

```sql
CREATE TABLE mq_messages (
    id              CHAR(36)     NOT NULL COMMENT 'UUIDv7（冪等性キー・時系列ソート対応）',
    topic           VARCHAR(255) NOT NULL COMMENT '論理イベント名（例: user.created）',
    partition_key   VARCHAR(255) NULL     COMMENT '順序保証・パーティション分散キー',
    payload         LONGBLOB     NOT NULL COMMENT 'シリアライズ済みイベント本体',
    metadata        JSON         NULL     COMMENT 'TraceID, Content-Type等のヘッダ情報',

    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING, PROCESSING, PUBLISHED, DEAD',

    claim_id        CHAR(36)     NULL     COMMENT '現在処理権を持つワーカーのUUID',
    lease_until     DATETIME(6)  NULL     COMMENT '処理権の有効期限（クラッシュ時の再取得用）',

    attempts        INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '送信試行回数',
    next_attempt_at DATETIME(6)  NOT NULL COMMENT '次回試行可能時刻',
    last_error      TEXT         NULL     COMMENT '直近の送信エラー詳細',

    published_at    DATETIME(6)  NULL     COMMENT 'MQへの送信完了時刻',
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (id),
    INDEX idx_poll (status, next_attempt_at, created_at),
    INDEX idx_lease (status, lease_until),
    INDEX idx_purge (status, published_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

*(※ アプリケーションおよび DB 接続のタイムゾーンはすべて **UTC** に統一すること)*

---

## 5. 監視・運用設計の標準方針

1. **メトリクス監視（Observability）**
   * Outbox 滞留件数（`status = 'PENDING'` の件数および最古レコードの経過時間）
   * 異常終端件数（`status = 'DEAD'` の新規発生、および DLQ トピックへの流入数）
   * 送受信スループット・処理レイテンシ・リトライ発生率
2. **障害復旧（リドライブ運用）**
   * **送信側 (`DEAD`):** `last_error` を調査・修正後、対象レコードの `status` を `PENDING`、`attempts` を `0` にリセットして再送する。
   * **受信側 (`DLQ`):** DLQ トピックに退避されたメッセージを運用CLI経由で元のトピックへ再投入する。
3. **データ肥大化防止（パージ運用）**
   * `status = 'PUBLISHED'` かつ `published_at` から一定期間（例: 7日）経過したレコードは、`idx_purge` を利用した定期バッチで物理削除する。