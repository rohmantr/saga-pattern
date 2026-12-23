// Command dlqctl inspects the dead-letter stream and replays one message to its
// original subject. Replay requires --yes and keeps the original event id.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
)

type dlqMessage struct {
	Subject  string
	Sequence uint64
	Header   nats.Header
	Data     []byte
}

func (m dlqMessage) header(key string) string {
	if m.Header == nil {
		return ""
	}
	return m.Header.Get(key)
}

func (m dlqMessage) envelope() (*pb.EventEnvelope, error) {
	return eventbus.UnmarshalEnvelope(m.Data)
}

func (m dlqMessage) eventID() (uuid.UUID, error) {
	env, err := m.envelope()
	if err != nil {
		return uuid.Nil, err
	}
	return uuid.Parse(env.GetEventId())
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "dlqctl:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return usage()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nc, err := eventbus.Connect(ctx, os.Getenv("NATS_URL"))
	if err != nil {
		return err
	}
	if nc == nil {
		return fmt.Errorf("NATS_URL is required")
	}
	defer nc.Close()
	js, err := eventbus.JetStream(nc)
	if err != nil {
		return err
	}

	switch args[0] {
	case "list":
		return list(ctx, js, args[1:])
	case "inspect":
		return inspect(ctx, js, args[1:])
	case "replay":
		return replay(ctx, js, args[1:])
	default:
		return usage()
	}
}

func usage() error {
	return fmt.Errorf("usage: dlqctl <list [--consumer X] [--limit N] | inspect <event-id|sequence> | replay <event-id|sequence> --yes>")
}

func list(ctx context.Context, js jetstream.JetStream, args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	consumer := fs.String("consumer", "", "filter by consumer name")
	limit := fs.Int("limit", 20, "maximum messages")
	if err := fs.Parse(args); err != nil {
		return err
	}
	msgs, err := fetch(ctx, js, *consumer, *limit)
	if err != nil {
		return err
	}
	if len(msgs) == 0 {
		fmt.Println("no messages")
		return nil
	}
	for _, msg := range msgs {
		evID, _ := msg.eventID()
		fmt.Printf("seq=%d consumer=%s subject=%s event_id=%s reason=%q\n",
			msg.Sequence, msg.header("X-DLQ-Consumer"), msg.Subject, evID.String(), msg.header("X-DLQ-Reason"))
	}
	return nil
}

func inspect(ctx context.Context, js jetstream.JetStream, args []string) error {
	if len(args) != 1 {
		return usage()
	}
	msg, err := resolve(ctx, js, args[0])
	if err != nil {
		return err
	}
	env, err := msg.envelope()
	if err != nil {
		return err
	}
	evID, err := uuid.Parse(env.GetEventId())
	if err != nil {
		return err
	}
	fmt.Printf("subject: %s\nevent_id: %s\nevent_type: %s\noriginal_subject: %s\nconsumer: %s\nreason: %s\n",
		msg.Subject, evID.String(), env.GetEventType(),
		msg.header("X-DLQ-Original-Subject"), msg.header("X-DLQ-Consumer"), msg.header("X-DLQ-Reason"))
	return nil
}

func replay(ctx context.Context, js jetstream.JetStream, args []string) error {
	yes := false
	ref := ""
	for _, arg := range args {
		switch {
		case arg == "--yes":
			yes = true
		case ref == "":
			ref = arg
		default:
			return usage()
		}
	}
	if ref == "" {
		return usage()
	}
	if !yes {
		return fmt.Errorf("replay requires --yes")
	}
	msg, err := resolve(ctx, js, ref)
	if err != nil {
		return err
	}
	evID, err := msg.eventID()
	if err != nil {
		return err
	}
	subject := msg.header("X-DLQ-Original-Subject")
	if subject == "" {
		return fmt.Errorf("message has no X-DLQ-Original-Subject header")
	}
	headers := map[string]string{}
	for key := range msg.Header {
		if strings.HasPrefix(key, "X-DLQ-") {
			continue
		}
		headers[key] = msg.header(key)
	}
	if err := eventbus.PublishRaw(ctx, js, subject, evID.String(), msg.Data, headers); err != nil {
		return err
	}
	fmt.Printf("replayed event_id=%s to %s\n", evID.String(), subject)
	return nil
}

func fetch(ctx context.Context, js jetstream.JetStream, consumer string, limit int) ([]dlqMessage, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be > 0")
	}
	st, err := js.Stream(ctx, eventbus.StreamDLQ)
	if err != nil {
		return nil, fmt.Errorf("dlq stream: %w", err)
	}
	filter := eventbus.SubjectPrefix + ".dlq.>"
	if consumer != "" {
		filter = eventbus.SubjectPrefix + ".dlq." + consumer
	}
	// Ephemeral consumer: a named one would linger in the stream after every run.
	cons, err := st.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		AckPolicy:         jetstream.AckNonePolicy,
		DeliverPolicy:     jetstream.DeliverAllPolicy,
		FilterSubject:     filter,
		InactiveThreshold: time.Minute,
	})
	if err != nil {
		return nil, fmt.Errorf("dlq consumer: %w", err)
	}
	batch, err := cons.Fetch(limit, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		return nil, fmt.Errorf("fetch: %w", err)
	}
	msgs := make([]dlqMessage, 0, limit)
	for msg := range batch.Messages() {
		m := dlqMessage{Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data()}
		if info, err := msg.Metadata(); err == nil {
			m.Sequence = info.Sequence.Stream
		}
		msgs = append(msgs, m)
	}
	if err := batch.Error(); err != nil {
		return nil, err
	}
	return msgs, nil
}

func resolve(ctx context.Context, js jetstream.JetStream, ref string) (dlqMessage, error) {
	if seq, err := strconv.ParseUint(ref, 10, 64); err == nil {
		st, err := js.Stream(ctx, eventbus.StreamDLQ)
		if err != nil {
			return dlqMessage{}, err
		}
		raw, err := st.GetMsg(ctx, seq)
		if err != nil {
			return dlqMessage{}, err
		}
		return dlqMessage{Subject: raw.Subject, Sequence: raw.Sequence, Header: raw.Header, Data: raw.Data}, nil
	}
	msgs, err := fetch(ctx, js, "", 1000)
	if err != nil {
		return dlqMessage{}, err
	}
	for _, msg := range msgs {
		evID, err := msg.eventID()
		if err == nil && evID.String() == ref {
			return msg, nil
		}
	}
	return dlqMessage{}, fmt.Errorf("event %s not found in DLQ", ref)
}
