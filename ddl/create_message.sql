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