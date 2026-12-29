package main

import (
	"context"
	"encoding/json"
	"errors"
	"go-mq-kit/example/metrics"
	"go-mq-kit/internal/queue"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	mysqldrv "go-mq-kit/internal/mysql"
	pulsardrv "go-mq-kit/internal/pulsar"

	"github.com/apache/pulsar-client-go/pulsar"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// orderCreatedEvent サンプル業務イベントのペイロード定義。
type orderCreatedEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Prometheus メトリクスコレクター初期化と公開サーバー起動
	promCollector, err := metrics.NewPrometheusCollector(prometheus.DefaultRegisterer, "example_pub")
	if err != nil {
		logger.Error("failed to initialize prometheus collector", slog.Any("error", err))
		os.Exit(1)
	}
	metricsSrv := startMetricsServer(":9091", logger)
	defer shutdownHTTPServer(metricsSrv, logger)

	// 2. MySQL 接続とドライバ初期化（parseTime=true と loc=UTC を必須指定）
	dsn := envOrDefault("MYSQL_DSN", "root:password@tcp(127.0.0.1:3306)/mq_demo?parseTime=true&loc=UTC")
	db, err := sqlx.ConnectContext(ctx, "mysql", dsn)
	if err != nil {
		logger.Error("failed to connect mysql", slog.Any("error", err))
		os.Exit(1)
	}
	defer func() { _ = db.Close() }()
	mysqlStore := mysqldrv.NewDriver(db)

	// 3. Apache Pulsar クライアントとドライバ初期化
	pulsarURL := envOrDefault("PULSAR_URL", "pulsar://localhost:6650")
	pClient, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:               pulsarURL,
		OperationTimeout:  10 * time.Second,
		ConnectionTimeout: 10 * time.Second,
	})
	if err != nil {
		logger.Error("failed to create pulsar client", slog.Any("error", err))
		os.Exit(1)
	}
	defer pClient.Close()

	pulsarDriver := pulsardrv.NewDriver(pClient)
	defer func() { _ = pulsarDriver.Close() }()

	// 4. OutboxPublisher と Relay ワーカー組み立て
	publisher := queue.NewOutboxPublisher(mysqlStore, promCollector)
	relay := queue.NewRelay(mysqlStore, pulsarDriver, queue.RelayConfig{
		PollInterval:     200 * time.Millisecond,
		RecoveryInterval: 10 * time.Second,
		BatchSize:        100,
		LeaseDuration:    30 * time.Second,
		MaxAttempts:      5,
		Logger:           logger,
		Metrics:          promCollector,
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := relay.Run(ctx); err != nil {
			logger.Error("relay worker exited with error", slog.Any("error", err))
		}
	}()

	// 5. サンプル業務トランザクションでのイベント発行デモ
	if err := runSamplePublish(ctx, db, publisher, logger); err != nil {
		logger.Error("sample publish failed", slog.Any("error", err))
	}

	// シグナル受信まで待機し、Relay の進行中バッチ完了を待つ
	<-ctx.Done()
	logger.Info("shutting down publisher process")
	wg.Wait()
}

// runSamplePublish 業務データの更新と同一トランザクション内で Outbox イベントを登録するデモ処理。
func runSamplePublish(ctx context.Context, db *sqlx.DB, pub queue.Publisher, logger *slog.Logger) error {
	tx, err := db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	event := orderCreatedEvent{
		OrderID: "ord-20261213-001",
		UserID:  "usr-1001",
		Amount:  4800,
	}
	payloadBytes, err := json.Marshal(event)
	if err != nil {
		return err
	}

	// 同一トランザクション（tx）を渡すことで業務テーブル更新とメッセージ登録の原子性を保証する
	msgID, err := pub.Publish(ctx, tx, queue.PublishInput{
		Topic:        "persistent://public/default/order.created",
		PartitionKey: event.UserID,
		Payload:      payloadBytes,
		Headers: map[string]string{
			"x-event-type": "OrderCreated",
		},
	})
	if err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	logger.Info("enqueued outbox message in business transaction", slog.String("message_id", msgID))
	return nil
}

// startMetricsServer Prometheus スクレイプ用 HTTP サーバーを非同期起動する。
func startMetricsServer(addr string, logger *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("starting metrics server", slog.String("addr", addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server error", slog.Any("error", err))
		}
	}()
	return srv
}

// shutdownHTTPServer HTTP サーバーをタイムアウト付きで安全に停止する。
func shutdownHTTPServer(srv *http.Server, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("failed to shutdown metrics server", slog.Any("error", err))
	}
}

// envOrDefault 環境変数の値を取得し、未設定の場合はデフォルト値を返す。
func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
