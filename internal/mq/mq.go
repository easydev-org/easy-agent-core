// Package mq is the message/lease seam. The NATS implementation uses
// JetStream KV for the single-writer turn lease, one JetStream stream +
// durable pull consumer per agent for the inbox, and core NATS pub/sub for
// wake hints. There is no fallback: NATS is a hard dependency.
package mq

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Message is one inbox item.
type Message struct {
	// StreamSeq is the JetStream stream sequence (stable across redeliveries of
	// the same message). Used as the inbox idempotency key when DedupKey is empty.
	StreamSeq uint64          `json:"stream_seq"`
	AgentID   string          `json:"agent_id"`
	Source    string          `json:"source"`
	Kind      string          `json:"kind"`
	Body      json.RawMessage `json:"body"`
	CallID    string          `json:"call_id,omitempty"`
	DedupKey  string          `json:"dedup_key,omitempty"`
	// ack acknowledges the message (JetStream ack).
	ack func() error
}

// ID returns a stable idempotency key for this inbox message: the producer's
// DedupKey when set, otherwise the JetStream stream sequence (same on every
// redelivery of the same message).
func (m *Message) ID() string {
	if m.DedupKey != "" {
		return m.DedupKey
	}
	if m.StreamSeq > 0 {
		return "seq:" + itoa(m.StreamSeq)
	}
	return ""
}

func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// Ack acknowledges delivery. Safe to call once.
func (m *Message) Ack() error {
	if m.ack == nil {
		return nil
	}
	return m.ack()
}

// Queue is the messaging + lease contract.
type Queue interface {
	// Publish enqueues a message for the agent and wakes subscribers.
	Publish(ctx context.Context, msg Message) error
	// Fetch pulls up to max unacknowledged messages for an agent from its
	// durable consumer. It does not block for longer than wait.
	Fetch(ctx context.Context, agentID string, max int, wait time.Duration) ([]Message, error)
	// Pending returns the number of unread messages for an agent.
	Pending(ctx context.Context, agentID string) (uint64, error)
	// Claim acquires the single-writer lease for an agent.
	Claim(ctx context.Context, agentID, token string, ttl time.Duration) (bool, error)
	// Renew refreshes the lease only when token still owns it.
	Renew(ctx context.Context, agentID, token string, ttl time.Duration) (bool, error)
	// Release drops the lease only when token still owns it.
	Release(ctx context.Context, agentID, token string) error
	// Wake publishes a hint that the agent may have new work.
	Wake(ctx context.Context, agentID string) error
	// SubscribeWake returns a channel of agent ids that may have new work.
	SubscribeWake() <-chan string
	// Ping verifies the backend is reachable.
	Ping(ctx context.Context) error
	Close()
}

var ErrLeaseLost = errors.New("lease lost")
