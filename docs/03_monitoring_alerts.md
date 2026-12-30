# 監視項目一覧（INDEX）

Transactional Outbox および非同期メッセージング基盤（`mq_*` メトリクス）における **可視化** と **検知** の一覧です。  
各アラートの詳細な原因・影響・調査手順・復旧確認は `docs/runbook/` 配下の個別ドキュメントを参照してください。

## 可視化（Grafana パネル）

| 対象 | 可視化内容 | なぜ必要か | PromQL |
| :--- | :--- | :--- | :--- |
| 送信スループット | 登録数と転送完了数の差分 | Relay の処理能力が流入に追いついているか把握するため | `sum by (topic) (rate(mq_enqueued_total[5m]))`<br>`sum by (topic) (rate(mq_relayed_total[5m]))` |
| 送信遅延 | Outbox Lag の p95 / p99 | 「動いているが遅れている」予兆を掴み、ワーカー数や間隔を調整するため | `histogram_quantile(0.95, sum by (le, topic) (rate(mq_relay_lag_seconds_bucket[5m])))` |
| 送信失敗内訳 | `retry` と `dead` の比率 | 一時的な瞬断か、恒常的な障害かを視覚的に切り分けるため | `sum by (topic, outcome) (rate(mq_relay_errors_total[5m]))` |
| リース回収 | 期限切れリースの回収レート | OOM Kill や DB 遅延によるワーカー詰まりの兆候を把握するため | `sum(rate(mq_lease_recovered_total[5m]))` |
| 受信処理時間 | コンシューマー処理時間の p99 | 外部 API 遅延や DB ロックによる消費スローダウンを特定するため | `histogram_quantile(0.99, sum by (le, topic, subscription) (rate(mq_consume_duration_seconds_bucket[5m])))` |

## 検知（PromQL アラート）

| アラート名 | 重要度 | 何を検知するか | PromQL | ランブック |
| :--- | :--- | :--- | :--- | :--- |
| `OutboxDeadMessagesDetected` | Critical | 送信側リトライ上限到達による `DEAD` 遷移 | `increase(mq_relay_errors_total{outcome="dead"}[5m]) > 0` | [01_outbox_dead_messages.md](./runbook/01_outbox_dead_messages.md) |
| `MessagingDLQMessagesDetected` | Critical | 受信側リトライ上限到達による `-dlq` 退避 | `increase(mq_dlq_sent_total[5m]) > 0` | [02_messaging_dlq_messages.md](./runbook/02_messaging_dlq_messages.md) |
| `OutboxRelayStalled` | Critical | `enqueued` 増加中に `relayed` が停止 | `sum by (topic) (rate(mq_enqueued_total[5m])) > 0 and sum by (topic) (rate(mq_relayed_total[5m])) == 0` | [03_outbox_relay_stalled.md](./runbook/03_outbox_relay_stalled.md) |
| `OutboxRelayLagHigh` | Warning | 作成〜送信完了の遅延（p95）が閾値超過 | `histogram_quantile(0.95, sum by (le, topic) (rate(mq_relay_lag_seconds_bucket[5m]))) > 60` | [04_outbox_relay_lag_high.md](./runbook/04_outbox_relay_lag_high.md) |
| `OutboxLeaseRecoverySpike` | Warning | リース期限切れ回収が短時間に多発 | `rate(mq_lease_recovered_total[5m]) > 1` | [05_outbox_lease_recovery_spike.md](./runbook/05_outbox_lease_recovery_spike.md) |
