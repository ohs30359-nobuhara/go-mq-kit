CREATE TABLE IF NOT EXISTS mq_messages (
    id              CHAR(36)     NOT NULL COMMENT 'メッセージ一意ID (UUIDv7)',
    topic           VARCHAR(255) NOT NULL COMMENT '宛先トピック名',
    partition_key   VARCHAR(255) NULL     COMMENT '順序保証・パーティション分散キー',
    payload         LONGBLOB     NOT NULL COMMENT 'イベントペイロード本体 (JSON等)',
    metadata        JSON         NULL     COMMENT 'TraceID等の拡張ヘッダ情報',
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING' COMMENT '状態 (PENDING, PROCESSING, PUBLISHED, DEAD)',
    claim_id        CHAR(36)     NULL     COMMENT '処理権を獲得したワーカーのロックID',
    lease_until     DATETIME(6)  NULL     COMMENT '処理権の有効期限 (UTC)',
    attempts        INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '送信試行回数',
    next_attempt_at DATETIME(6)  NOT NULL COMMENT '次回送信試行可能日時 (UTC)',
    last_error      TEXT         NULL     COMMENT '直近の送信エラー内容',
    published_at    DATETIME(6)  NULL     COMMENT 'ブローカー送信完了日時 (UTC)',
    created_at      DATETIME(6)  NOT NULL COMMENT 'レコード作成日時 (UTC)',
    updated_at      DATETIME(6)  NOT NULL COMMENT 'レコード最終更新日時 (UTC)',

    PRIMARY KEY (id),

    -- Phase 2: Relay ワーカーによる送信対象取得 (WHERE status = 'PENDING' AND next_attempt_at <= ? ORDER BY next_attempt_at, created_at)
    INDEX idx_status_next_attempt (status, next_attempt_at, created_at),

    -- Phase 5: 異常終了ワーカーのリース期限切れ回収 (WHERE status = 'PROCESSING' AND lease_until < ?)
    INDEX idx_status_lease_until (status, lease_until),

    -- Maintenance (Purge): 送信済みレコードの定期パージ (WHERE status = 'PUBLISHED' AND published_at < ? ORDER BY published_at)
    INDEX idx_status_published_at (status, published_at),

    -- Maintenance (Redrive): DEAD レコードのトピック別検索・再送復帰 (WHERE status = 'DEAD' AND topic = ? ORDER BY updated_at)
    INDEX idx_status_topic_updated (status, topic, updated_at)
) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci
  COMMENT='Transactional Outbox メッセージテーブル';