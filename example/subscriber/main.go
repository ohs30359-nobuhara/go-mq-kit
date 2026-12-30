package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go-mq-kit/example/metrics"
	"go-mq-kit/internal/queue"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	pulsardrv "go-mq-kit/internal/pulsar"
)

// orderCreatedEvent 受信するイベントペイロード定義。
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
	promCollector, err := metrics.NewPrometheusCollector(prometheus.DefaultRegisterer, "example_sub")
	if err != nil {
		logger.Error("failed to initialize prometheus collector", slog.Any("error", err))
		os.Exit(1)
	}
	metricsSrv := startMetricsServer(":9092", logger)
	defer shutdownHTTPServer(metricsSrv, logger)

	// 2. Apache Pulsar クライアントとドライバ初期化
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

	// 3. リトライ・DLQ ミドルウェア付き Subscriber 組み立て
	subscriber := queue.NewSubscriber(pulsarDriver, queue.SubscriberConfig{
		MaxRetries:  3,
		BaseBackoff: 500 * time.Millisecond,
		MaxBackoff:  5 * time.Second,
		Logger:      logger,
		Metrics:     promCollector,
	})

	topic := "persistent://public/default/order.created"
	subscription := "billing-service-sub"

	// 4. メッセージ購読開始（ctx キャンセルまでブロックする）
	if err := subscriber.Subscribe(ctx, topic, subscription, handleOrderCreated(logger)); err != nil {
		logger.Error("subscriber stopped with error", slog.Any("error", err))
		os.Exit(1)
	}

	logger.Info("subscriber process stopped gracefully")
}

// handleOrderCreated 受信した注文作成イベントを処理する業務ハンドラー。
func handleOrderCreated(logger *slog.Logger) queue.MessageHandler {
	return func(ctx context.Context, msg queue.Message) error {
		var event orderCreatedEvent
		if err := json.Unmarshal(msg.Payload, &event); err != nil {
			// デシリアライズ不能な不正ペイロードはリトライしても回復しないためエラーを返し DLQ へ送る
			return fmt.Errorf("unmarshal order event: %w", err)
		}

		logger.InfoContext(ctx, "processed order created event",
			slog.String("message_id", msg.ID),
			slog.String("order_id", event.OrderID),
			slog.String("user_id", event.UserID),
			slog.Int64("amount", event.Amount),
		)
		return nil
	}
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
