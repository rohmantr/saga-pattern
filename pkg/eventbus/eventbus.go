package eventbus

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/config"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
)

const (
	StreamTransfer = "TRANSFER"
	StreamRisk     = "RISK"
	StreamLedger   = "LEDGER"
	StreamDLQ      = "DLQ"
	StreamAudit    = "AUDIT"

	SubjectPrefix = "payflow"

	SubjectTransferInitiated      = "payflow.transfer.initiated.v1"
	SubjectRiskApproved           = "payflow.risk.approved.v1"
	SubjectRiskRejected           = "payflow.risk.rejected.v1"
	SubjectLedgerHoldRequested    = "payflow.ledger.hold.requested.v1"
	SubjectLedgerFundsHeld        = "payflow.ledger.funds.held.v1"
	SubjectLedgerHoldFailed       = "payflow.ledger.hold.failed.v1"
	SubjectLedgerCaptureRequested = "payflow.ledger.capture.requested.v1"
	SubjectLedgerTransferCaptured = "payflow.ledger.transfer.captured.v1"
	SubjectLedgerCaptureFailed    = "payflow.ledger.capture.failed.v1"
	SubjectLedgerReleaseRequested = "payflow.ledger.release.requested.v1"
	SubjectLedgerFundsReleased    = "payflow.ledger.funds.released.v1"
	SubjectTransferCompleted      = "payflow.transfer.completed.v1"
	SubjectTransferFailed         = "payflow.transfer.failed.v1"
	SubjectAuditRecord            = "payflow.audit.record.v1"

	HeaderTraceparent   = "traceparent"
	HeaderCorrelationID = "correlation_id"
)

// StreamSpec describes a JetStream stream to provision.
type StreamSpec struct {
	Name     string
	Subjects []string
	MaxAge   time.Duration
}

// Streams is the canonical set for M3: TRANSFER, RISK, LEDGER, DLQ, AUDIT.
var Streams = []StreamSpec{
	{Name: StreamTransfer, Subjects: []string{SubjectPrefix + ".transfer.>"}, MaxAge: 7 * 24 * time.Hour},
	{Name: StreamRisk, Subjects: []string{SubjectPrefix + ".risk.>"}, MaxAge: 7 * 24 * time.Hour},
	{Name: StreamLedger, Subjects: []string{SubjectPrefix + ".ledger.>"}, MaxAge: 7 * 24 * time.Hour},
	{Name: StreamDLQ, Subjects: []string{SubjectPrefix + ".dlq.>"}, MaxAge: 30 * 24 * time.Hour},
	{Name: StreamAudit, Subjects: []string{SubjectPrefix + ".audit.>"}, MaxAge: 30 * 24 * time.Hour},
}

// Config is the eventbus runtime configuration.
type Config struct {
	NATSURL string
	// NATSUser/NATSPassword authenticate per-service (deploy/nats/nats.conf);
	// empty keeps the unauthenticated local default.
	NATSUser      string
	NATSPassword  string
	MaxDeliver    int
	AckWait       time.Duration
	MaxAckPending int
	DedupWindow   time.Duration
	BackOff       []time.Duration
}

// DefaultConfig returns M3 defaults: 5 deliveries, 30s ack wait, 100 ack pending, 5m dedup window.
func DefaultConfig() Config {
	return Config{
		MaxDeliver:    5,
		AckWait:       30 * time.Second,
		MaxAckPending: 100,
		DedupWindow:   5 * time.Minute,
		BackOff:       []time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute},
	}
}

// LoadConfig reads optional NATS/JetStream settings from the environment.
func LoadConfig() (Config, error) {
	cfg := DefaultConfig()
	cfg.NATSURL = config.String("NATS_URL", "")
	cfg.NATSUser = config.String("NATS_USER", "")
	cfg.NATSPassword = config.String("NATS_PASSWORD", "")

	maxDeliver, err := config.Int("JETSTREAM_MAX_DELIVER", cfg.MaxDeliver)
	if err != nil {
		return Config{}, err
	}
	if maxDeliver <= 0 {
		return Config{}, errors.New("config: JETSTREAM_MAX_DELIVER must be > 0")
	}
	cfg.MaxDeliver = maxDeliver

	ackWait, err := config.Duration("JETSTREAM_ACK_WAIT", cfg.AckWait)
	if err != nil {
		return Config{}, err
	}
	if ackWait <= 0 {
		return Config{}, errors.New("config: JETSTREAM_ACK_WAIT must be > 0")
	}
	cfg.AckWait = ackWait

	maxAckPending, err := config.Int("JETSTREAM_MAX_ACK_PENDING", cfg.MaxAckPending)
	if err != nil {
		return Config{}, err
	}
	if maxAckPending <= 0 {
		return Config{}, errors.New("config: JETSTREAM_MAX_ACK_PENDING must be > 0")
	}
	cfg.MaxAckPending = maxAckPending

	dedupWindow, err := config.Duration("JETSTREAM_DEDUP_WINDOW", cfg.DedupWindow)
	if err != nil {
		return Config{}, err
	}
	if dedupWindow <= 0 {
		return Config{}, errors.New("config: JETSTREAM_DEDUP_WINDOW must be > 0")
	}
	cfg.DedupWindow = dedupWindow
	return cfg, nil
}

// Connect returns a NATS connection, or nil when url is empty (degraded mode).
func Connect(ctx context.Context, url string) (*nats.Conn, error) {
	return ConnectWithCredentials(ctx, url, "", "")
}

// ConnectWithCredentials is Connect with optional NATS_USER/NATS_PASSWORD;
// empty credentials keep the unauthenticated behavior of local dev.
func ConnectWithCredentials(ctx context.Context, url, user, password string) (*nats.Conn, error) {
	if url == "" {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	opts := []nats.Option{
		nats.Name("saga-pattern"),
		nats.Timeout(5 * time.Second),
		nats.ReconnectWait(2 * time.Second),
	}
	if user != "" {
		opts = append(opts, nats.UserInfo(user, password))
	}
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		return nil, fmt.Errorf("eventbus: connect nats: %w", err)
	}
	return nc, nil
}

// JetStream returns a JetStream client, or nil when nc is nil.
func JetStream(nc *nats.Conn) (jetstream.JetStream, error) {
	if nc == nil {
		return nil, nil
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("eventbus: jetstream: %w", err)
	}
	return js, nil
}

// EnsureStreams creates or updates the canonical streams idempotently.
func EnsureStreams(ctx context.Context, js jetstream.JetStream, cfg Config) error {
	if js == nil {
		return nil
	}
	dedup := cfg.DedupWindow
	if dedup <= 0 {
		dedup = DefaultConfig().DedupWindow
	}
	for _, s := range Streams {
		_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
			Name:       s.Name,
			Subjects:   s.Subjects,
			Retention:  jetstream.LimitsPolicy,
			MaxAge:     s.MaxAge,
			Storage:    jetstream.FileStorage,
			Replicas:   1,
			Discard:    jetstream.DiscardOld,
			Duplicates: dedup,
		})
		if err != nil {
			return fmt.Errorf("eventbus: ensure stream %s: %w", s.Name, err)
		}
	}
	return nil
}

// NewEnvelope wraps a typed protobuf payload in EventEnvelope and returns both
// the envelope and its serialized bytes.
func NewEnvelope(eventID uuid.UUID, eventType string, version int32, producer string, aggregateID, correlationID uuid.UUID, causationID, traceID string, msg proto.Message) (*pb.EventEnvelope, []byte, error) {
	if eventID == uuid.Nil {
		var err error
		eventID, err = uuid.NewV7()
		if err != nil {
			return nil, nil, err
		}
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return nil, nil, fmt.Errorf("eventbus: marshal payload %s: %w", eventType, err)
	}
	env := &pb.EventEnvelope{
		EventId:       eventID.String(),
		EventType:     eventType,
		Version:       version,
		OccurredAt:    time.Now().UTC().Format(time.RFC3339Nano),
		Producer:      producer,
		AggregateId:   aggregateID.String(),
		CorrelationId: correlationID.String(),
		CausationId:   causationID,
		TraceId:       traceID,
		Payload:       payload,
		PayloadType:   string(msg.ProtoReflect().Descriptor().FullName()),
	}
	raw, err := proto.Marshal(env)
	if err != nil {
		return nil, nil, fmt.Errorf("eventbus: marshal envelope %s: %w", eventType, err)
	}
	return env, raw, nil
}

// UnmarshalEnvelope decodes a serialized EventEnvelope.
func UnmarshalEnvelope(data []byte) (*pb.EventEnvelope, error) {
	var env pb.EventEnvelope
	if err := proto.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("eventbus: unmarshal envelope: %w", err)
	}
	return &env, nil
}

// PublishRaw publishes serialized envelope bytes with Nats-Msg-Id and headers.
func PublishRaw(ctx context.Context, js jetstream.JetStream, subject, eventID string, data []byte, headers map[string]string) error {
	if js == nil {
		return nil
	}
	hdr := nats.Header{}
	for k, v := range headers {
		if v != "" {
			hdr.Set(k, v)
		}
	}
	m := &nats.Msg{
		Subject: subject,
		Header:  hdr,
		Data:    data,
	}
	if _, err := js.PublishMsg(ctx, m, jetstream.WithMsgID(eventID)); err != nil {
		return fmt.Errorf("eventbus: publish %s: %w", subject, err)
	}
	return nil
}

// Publish marshals env and publishes it with Nats-Msg-Id = env.EventId and trace headers.
func Publish(ctx context.Context, js jetstream.JetStream, subject string, env *pb.EventEnvelope) error {
	if js == nil {
		return nil
	}
	data, err := proto.Marshal(env)
	if err != nil {
		return fmt.Errorf("eventbus: marshal envelope: %w", err)
	}
	headers := map[string]string{
		HeaderTraceparent:   env.GetTraceId(),
		HeaderCorrelationID: env.GetCorrelationId(),
	}
	return PublishRaw(ctx, js, subject, env.GetEventId(), data, headers)
}

// ConsumerConfig configures a durable pull consumer.
type ConsumerConfig struct {
	Stream         string
	Durable        string
	FilterSubject  string
	FilterSubjects []string
	MaxDeliver     int
	AckWait        time.Duration
	MaxAckPending  int
	BackOff        []time.Duration
}

// EnsureConsumer creates or updates a durable pull consumer on the stream.
func EnsureConsumer(ctx context.Context, js jetstream.JetStream, cc ConsumerConfig) (jetstream.Consumer, error) {
	if js == nil {
		return nil, nil
	}
	cfg := jetstream.ConsumerConfig{
		Durable:       cc.Durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxDeliver:    cc.MaxDeliver,
		AckWait:       cc.AckWait,
		MaxAckPending: cc.MaxAckPending,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
	}
	if len(cc.FilterSubjects) > 0 {
		cfg.FilterSubjects = cc.FilterSubjects
	} else {
		cfg.FilterSubject = cc.FilterSubject
	}
	if len(cc.BackOff) > 0 {
		bo := cc.BackOff
		if cc.MaxDeliver > 0 && len(bo) > cc.MaxDeliver {
			bo = bo[:cc.MaxDeliver]
		}
		cfg.BackOff = bo
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, cc.Stream, cfg)
	if err != nil {
		return nil, fmt.Errorf("eventbus: ensure consumer %s on %s: %w", cc.Durable, cc.Stream, err)
	}
	return cons, nil
}

// Consume runs handler for each message until ctx is cancelled, then drains.
func Consume(ctx context.Context, cons jetstream.Consumer, handler func(context.Context, jetstream.Msg)) error {
	if cons == nil {
		return nil
	}
	cc, err := cons.Consume(func(msg jetstream.Msg) {
		handler(ctx, msg)
	})
	if err != nil {
		return fmt.Errorf("eventbus: consume: %w", err)
	}
	<-ctx.Done()
	cc.Drain()
	<-cc.Closed()
	return nil
}

// BackoffDelay returns the retry delay for a 1-based delivery attempt plus up to 20% jitter.
func BackoffDelay(attempt uint64, schedule []time.Duration) time.Duration {
	if len(schedule) == 0 {
		schedule = DefaultConfig().BackOff
	}
	idx := 0
	for i := uint64(1); i < attempt && idx < len(schedule)-1; i++ {
		idx++
	}
	base := schedule[idx]
	if base <= 0 {
		return 0
	}
	jitterMax := max(int64(base/5), 1)
	n, err := rand.Int(rand.Reader, big.NewInt(jitterMax))
	if err != nil {
		return base
	}
	return base + time.Duration(n.Int64())
}

// RouteToDLQ publishes a failed/poison message to payflow.dlq.<consumer> with reason headers.
func RouteToDLQ(ctx context.Context, js jetstream.JetStream, consumer string, msg jetstream.Msg, reason string) error {
	if js == nil {
		return nil
	}
	hdr := nats.Header{}
	for k, vals := range msg.Headers() {
		for _, v := range vals {
			hdr.Add(k, v)
		}
	}
	hdr.Set("X-DLQ-Consumer", consumer)
	hdr.Set("X-DLQ-Original-Subject", msg.Subject())
	hdr.Set("X-DLQ-Reason", reason)
	dlqMsg := &nats.Msg{
		Subject: SubjectPrefix + ".dlq." + consumer,
		Header:  hdr,
		Data:    msg.Data(),
	}
	if _, err := js.PublishMsg(ctx, dlqMsg); err != nil {
		return fmt.Errorf("eventbus: dlq publish %s: %w", consumer, err)
	}
	return nil
}

// HeaderValue returns the first value for key from msg headers, or empty string.
func HeaderValue(msg jetstream.Msg, key string) string {
	if msg == nil || msg.Headers() == nil {
		return ""
	}
	return msg.Headers().Get(key)
}

// IsErrStreamNotFound reports whether err indicates a missing stream.
func IsErrStreamNotFound(err error) bool {
	return errors.Is(err, jetstream.ErrStreamNotFound)
}
