package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	streamName  = "AGENT_INBOX"
	leaseBucket = "easy-agent-leases"
	wakeSubject = "agent.wake.*"
)

// NATS implements Queue with JetStream KV leases, a JetStream stream with a
// durable pull consumer per agent, and core NATS pub/sub for wake hints.
type NATS struct {
	nc *nats.Conn
	js jetstream.JetStream
	kv jetstream.KeyValue

	mu   sync.Mutex
	cons map[string]jetstream.Consumer // agentID -> durable consumer
	subs map[string]jetstream.ConsumeContext
	wake chan string
}

// NewNATS connects to NATS. It is a hard dependency: any error is returned and
// the caller must fail startup.
func NewNATS(url string) (*NATS, error) {
	nc, err := nats.Connect(url, nats.Name("easy-agent"), nats.Timeout(5*time.Second))
	if err != nil {
		return nil, fmt.Errorf("nats connect: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{"agent.inbox.*"},
		MaxAge:   30 * 24 * time.Hour,
		MaxMsgs:  100000,
		Storage:  jetstream.FileStorage,
	}); err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream stream: %w", err)
	}
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:       leaseBucket,
		TTL:          30 * time.Second,
		MaxValueSize: 256,
		History:      1,
	})
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream kv: %w", err)
	}
	n := &NATS{nc: nc, js: js, kv: kv, cons: map[string]jetstream.Consumer{}, subs: map[string]jetstream.ConsumeContext{}, wake: make(chan string, 1024)}
	if _, err := nc.Subscribe(wakeSubject, func(m *nats.Msg) {
		agent := strings.TrimPrefix(m.Subject, "agent.wake.")
		select {
		case n.wake <- agent:
		default:
		}
	}); err != nil {
		nc.Close()
		return nil, err
	}
	if err := nc.Flush(); err != nil {
		nc.Close()
		return nil, err
	}
	return n, nil
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "x"
	}
	return b.String()
}

func (q *NATS) consumerFor(ctx context.Context, agentID string) (jetstream.Consumer, error) {
	q.mu.Lock()
	if c, ok := q.cons[agentID]; ok {
		q.mu.Unlock()
		return c, nil
	}
	q.mu.Unlock()
	c, err := q.js.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Durable:       "turn_" + sanitize(agentID),
		FilterSubject: "agent.inbox." + agentID,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       2 * time.Minute,
		MaxDeliver:    -1,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
	})
	if err != nil {
		return nil, err
	}
	q.mu.Lock()
	q.cons[agentID] = c
	q.mu.Unlock()
	return c, nil
}

func (q *NATS) Publish(ctx context.Context, m Message) error {
	body := m.Body
	if len(body) == 0 {
		body = json.RawMessage(`{}`)
	}
	wire := struct {
		AgentID  string          `json:"agent_id"`
		Source   string          `json:"source"`
		Kind     string          `json:"kind"`
		Body     json.RawMessage `json:"body"`
		CallID   string          `json:"call_id,omitempty"`
		DedupKey string          `json:"dedup_key,omitempty"`
	}{m.AgentID, m.Source, m.Kind, body, m.CallID, m.DedupKey}
	data, err := json.Marshal(wire)
	if err != nil {
		return err
	}
	msg := &nats.Msg{Subject: "agent.inbox." + m.AgentID, Data: data}
	if m.DedupKey != "" {
		msg.Header = nats.Header{"Nats-Msg-Id": []string{m.DedupKey}}
	}
	if _, err := q.js.PublishMsg(ctx, msg); err != nil && !strings.Contains(err.Error(), "duplicate") {
		return err
	}
	_ = q.nc.Publish("agent.wake."+m.AgentID, []byte(m.AgentID))
	_ = q.nc.FlushTimeout(2 * time.Second)
	return nil
}

func (q *NATS) Fetch(ctx context.Context, agentID string, max int, wait time.Duration) ([]Message, error) {
	c, err := q.consumerFor(ctx, agentID)
	if err != nil {
		return nil, err
	}
	if max <= 0 {
		max = 1
	}
	batch, err := c.Fetch(max, jetstream.FetchMaxWait(wait))
	if err != nil {
		return nil, err
	}
	var out []Message
	for m := range batch.Messages() {
		var wire struct {
			AgentID  string          `json:"agent_id"`
			Source   string          `json:"source"`
			Kind     string          `json:"kind"`
			Body     json.RawMessage `json:"body"`
			CallID   string          `json:"call_id,omitempty"`
			DedupKey string          `json:"dedup_key,omitempty"`
		}
		_ = json.Unmarshal(m.Data(), &wire)
		jm := m
		ack := func() error { return jm.Ack() }
		var seq uint64
		if md, merr := jm.Metadata(); merr == nil && md != nil {
			seq = md.Sequence.Stream
		}
		out = append(out, Message{
			StreamSeq: seq, AgentID: wire.AgentID, Source: wire.Source, Kind: wire.Kind,
			Body: wire.Body, CallID: wire.CallID, DedupKey: wire.DedupKey, ack: ack,
		})
	}
	if err := batch.Error(); err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, nats.ErrTimeout) {
		return out, err
	}
	return out, nil
}

func (q *NATS) Pending(ctx context.Context, agentID string) (uint64, error) {
	c, err := q.consumerFor(ctx, agentID)
	if err != nil {
		return 0, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.NumPending + uint64(info.NumAckPending), nil
}

func (q *NATS) Claim(ctx context.Context, agentID, token string, ttl time.Duration) (bool, error) {
	key := "lease." + agentID
	_, err := q.kv.Create(ctx, key, []byte(token))
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, jetstream.ErrKeyExists) {
		return false, err
	}
	// Key exists: either still owned by someone, or expired between checks.
	entry, gerr := q.kv.Get(ctx, key)
	if gerr != nil {
		if errors.Is(gerr, jetstream.ErrKeyNotFound) {
			_, cerr := q.kv.Create(ctx, key, []byte(token))
			if cerr == nil {
				return true, nil
			}
			return false, nil
		}
		return false, gerr
	}
	if string(entry.Value()) == token {
		// Already ours; refresh TTL by updating with the current revision.
		if _, uerr := q.kv.Update(ctx, key, []byte(token), entry.Revision()); uerr == nil {
			return true, nil
		}
	}
	return false, nil
}

func (q *NATS) Renew(ctx context.Context, agentID, token string, ttl time.Duration) (bool, error) {
	key := "lease." + agentID
	entry, err := q.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	if string(entry.Value()) != token {
		return false, nil
	}
	if _, err := q.kv.Update(ctx, key, []byte(token), entry.Revision()); err != nil {
		slog.Warn("lease renew failed", "agent", agentID, "err", err)
		return false, nil
	}
	return true, nil
}

func (q *NATS) Release(ctx context.Context, agentID, token string) error {
	key := "lease." + agentID
	entry, err := q.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil
		}
		return err
	}
	if string(entry.Value()) != token {
		return nil // not ours
	}
	return q.kv.Delete(ctx, key, jetstream.LastRevision(entry.Revision()))
}

func (q *NATS) Wake(ctx context.Context, agentID string) error {
	_ = q.nc.Publish("agent.wake."+agentID, []byte(agentID))
	return q.nc.FlushTimeout(2 * time.Second)
}

func (q *NATS) SubscribeWake() <-chan string { return q.wake }

func (q *NATS) Ping(ctx context.Context) error {
	if !q.nc.IsConnected() {
		return errors.New("nats not connected")
	}
	if _, err := q.kv.Get(ctx, "lease.__ping__"); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	return nil
}

func (q *NATS) Conn() *nats.Conn { return q.nc }

func (q *NATS) Close() { q.nc.Close() }
