package queue

import "time"

// Status mq_messages.status のライフサイクル状態を表す。
//
// 状態遷移ルール:
//   - 新規作成時            -> StatusPending
//   - ワーカーが処理権取得時 -> StatusProcessing
//   - MQへの送信成功時       -> StatusPublished (正常終了)
//   - MQへの送信失敗(再試行可) -> StatusPending   (next_attempt_at を未来にずらして戻す)
//   - MQへの送信失敗(上限到達) -> StatusDead      (自動リトライ停止・運用介入待ち)
type Status string

const (
	// StatusPending 「送信待ち」または「一時失敗後のリトライ待機中」を表す。
	//
	// この状態になるタイミング:
	//   1. Publisher.Publish() で業務トランザクションと共に新規 INSERT された直後（初期状態）
	//   2. Relay ワーカーが MQ への送信に失敗し、attempts < maxAttempts のため再試行待ちに戻した時
	//
	// 次の遷移:
	//   now >= next_attempt_at を満たした時点で、Relay ワーカーに Claim され StatusProcessing へ遷移
	StatusPending Status = "PENDING"

	// StatusProcessing 「いずれかの Relay ワーカーが処理権（Lease）を取得し、現在 MQ へ送信中」を表す。
	//
	// この状態になるタイミング:
	//   - Relay ワーカーが ClaimPending() を実行し、claim_id と lease_until をセットした時
	//
	// 次の遷移:
	//   - 送信成功時: StatusPublished へ遷移する。
	//   - 送信失敗時: リトライ可能なら StatusPending へ戻り、上限到達なら StatusDead へ遷移する。
	//   - 異常終了時: ワーカーのクラッシュ等で更新されず now > lease_until となった場合、
	//                 別ワーカーによって「リース期限切れ」として再 Claim され、上書き取得される。
	StatusProcessing Status = "PROCESSING"

	// StatusPublished 「MQ ブローカーへの送信（Publish）が正常に完了した終端状態」を表す。
	//
	// この状態になるタイミング:
	//   - BrokerProducer.Publish() がエラーなく完了し、Relay ワーカーが MarkPublished() を実行した時
	//
	// 次の遷移:
	//   なし（原則として再送信されない）。published_at から一定期間経過後、パージバッチで物理削除される。
	StatusPublished Status = "PUBLISHED"

	// StatusDead 「最大リトライ回数（maxAttempts）に到達し、自動送信を諦めた異常終端状態」を表す。
	//
	// この状態になるタイミング:
	//   - BrokerProducer.Publish() が連続して失敗し、attempts >= maxAttempts に達して MarkDead() が呼ばれた時
	//
	// 次の遷移:
	//   自動では遷移しない（監視アラートの発報対象）。
	//   運用者が last_error を調査・障害復旧した後、リドライブ処理で StatusPending に戻すことで再送可能。
	StatusDead Status = "DEAD"
)

// Message ブローカー非依存の共通メッセージモデル（送受信・ドライバ間で共通利用）
type Message struct {
	ID           string            // 一意ID（UUIDv7）
	Topic        string            // 宛先トピック（例: "user.created"）
	PartitionKey string            // 順序保証・パーティションキー（任意）
	Payload      []byte            // シリアライズ済みデータ本体
	Headers      map[string]string // TraceID, Content-Type 等のメタデータ
	CreatedAt    time.Time         // イベント発生時刻（UTC）
}

// OutboxMessage  MySQL (mq_messages) の永続化レコード（リレー制御用メタデータを含む）
type OutboxMessage struct {
	Message

	Status Status // 現在のライフサイクル状態（PENDING / PROCESSING / PUBLISHED / DEAD）

	// --- 排他制御（Lease / Claim）用フィールド ---
	// 複数台の Relay ワーカーが並行稼働しても二重送信・競合更新を防ぐために使用する。
	ClaimID    string     // StatusProcessing の間、処理権を保持しているワーカーのUUID（解放時は空文字）
	LeaseUntil *time.Time // ClaimID の有効期限（UTC）。この時刻を過ぎても PROCESSING のままならワーカー異常終了とみなす

	// --- リトライ・障害追跡用フィールド ---
	Attempts      uint32     // これまでに MQ 送信を試行した回数（初回失敗時に 1 になる）
	NextAttemptAt time.Time  // 次回送信を試行してよい時刻（UTC）。指数バックオフ計算により未来時刻がセットされる
	LastError     string     // 直近の送信失敗時のエラーメッセージ（原因調査用）
	PublishedAt   *time.Time // StatusPublished に遷移した完了時刻（UTC）
	UpdatedAt     time.Time  // レコード最終更新時刻（UTC）
}
