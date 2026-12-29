package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Lease / recovery / inbox-idempotency / outbox helpers.
//
// These implement the "recovery is a property of the database" model:
//   - agents.claim_at/claim_owner/claim_expires_at is a durable write-ahead
//     intent that a turn is in flight. A claim left behind with no terminal
//     is the signature of a process that died mid-turn; recovery scans it.
//   - agents.resume_attempts is a durable per-turn retry budget.
//   - agent_inbox_seen(agent_id, msg_id) makes folding an inbox message into
//     the message chain idempotent across redeliveries/crashes.
//   - outbox is a transactional notification queue: state changes and the
//     pending notification commit together; a dispatcher publishes and marks.
//   - No LISTEN/NOTIFY, no triggers, no views, no RETURNING, no SKIP LOCKED:
//     only conditional UPDATEs + RowsAffected + transactions (SQLite/PG/MySQL).

// ClaimLease acquires the single-writer turn lease for an agent using a
// conditional UPDATE (optimistic CAS). Succeeds when the agent is unclaimed
// or its claim has expired.
func (s *Store) ClaimLease(ctx context.Context, agentID, owner string, ttl time.Duration) (bool, error) {
	now := time.Now().UnixMilli()
	exp := now + ttl.Milliseconds()
	res, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_at=?, claim_owner=?, claim_expires_at=?
		WHERE id=? AND (claim_at=0 OR claim_expires_at < ?)`, now, owner, exp, agentID, now)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// RenewLease extends a lease only while owner still holds it.
func (s *Store) RenewLease(ctx context.Context, agentID, owner string, ttl time.Duration) (bool, error) {
	exp := time.Now().UnixMilli() + ttl.Milliseconds()
	res, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_expires_at=? WHERE id=? AND claim_owner=? AND claim_at<>0`, exp, agentID, owner)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ReleaseLease clears the claim when owner still holds it. resetAttempts is
// true for a terminal turn (budget is per-turn) and false when handing the
// claim over on shutdown (keep the attempts counter for the next boot).
func (s *Store) ReleaseLease(ctx context.Context, agentID, owner string, resetAttempts bool) error {
	if resetAttempts {
		_, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_at=0, claim_owner='', claim_expires_at=0, resume_attempts=0 WHERE id=? AND claim_owner=?`, agentID, owner)
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_at=0, claim_owner='', claim_expires_at=0 WHERE id=? AND claim_owner=?`, agentID, owner)
	return err
}

// MarkClaimShutdown keeps the claim but marks it expired so the next boot can
// take over immediately (graceful shutdown: the turn is interrupted, not done).
func (s *Store) MarkClaimShutdown(ctx context.Context, agentID, owner string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_expires_at=0 WHERE id=? AND claim_owner=?`, agentID, owner)
	return err
}

// ClaimedAgent is an agent row with a live (or orphaned) execution claim.
type ClaimedAgent struct {
	AgentID        string
	ClaimOwner     string
	ClaimAt        int64
	ResumeAttempts int
}

// ListClaimedAgents returns every agent with a claim set (orphaned or live).
// At boot there is no live owner in this process, so all are orphaned.
func (s *Store) ListClaimedAgents(ctx context.Context) ([]ClaimedAgent, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, claim_owner, claim_at, resume_attempts FROM agents WHERE claim_at<>0 ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ClaimedAgent
	for rows.Next() {
		var c ClaimedAgent
		if err := rows.Scan(&c.AgentID, &c.ClaimOwner, &c.ClaimAt, &c.ResumeAttempts); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// BumpResumeAttempts durably increments and returns the per-turn resume count.
// Returns (0, false) when the agent no longer exists.
func (s *Store) BumpResumeAttempts(ctx context.Context, agentID string) (int, bool, error) {
	// Read-modify-write in a transaction (no RETURNING: MySQL compatible).
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback() }()
	var n int
	err = tx.QueryRowContext(ctx, `SELECT resume_attempts FROM agents WHERE id=?`, agentID).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	n++
	if _, err := tx.ExecContext(ctx, `UPDATE agents SET resume_attempts=? WHERE id=?`, n, agentID); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return n, true, nil
}

// ClearClaimForced clears a claim regardless of owner (used when the resume
// budget is exhausted and the turn is terminalized).
func (s *Store) ClearClaimForced(ctx context.Context, agentID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_at=0, claim_owner='', claim_expires_at=0, resume_attempts=0 WHERE id=?`, agentID)
	return err
}

// ---------------- inbox idempotency ----------------

// MarkInboxSeen records (agent, msgID) as folded into the message chain.
// Returns true when newly recorded, false when it was already seen (a
// redelivered inbox message must not be appended twice).
func (s *Store) MarkInboxSeen(ctx context.Context, agentID, msgID string) (bool, error) {
	if msgID == "" {
		return true, nil
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO agent_inbox_seen(agent_id, msg_id) VALUES(?,?) ON CONFLICT(agent_id,msg_id) DO NOTHING`, agentID, msgID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// InboxSeen reports whether msgID was already folded for this agent.
func (s *Store) InboxSeen(ctx context.Context, agentID, msgID string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM agent_inbox_seen WHERE agent_id=? AND msg_id=?`, agentID, msgID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// ---------------- transactional outbox ----------------

// OutboxItem is one pending notification to publish (inbox message).
type OutboxItem struct {
	ID        string
	AgentID   string
	Source    string
	Kind      string
	Body      string
	CallID    string
	DedupKey  string
	CreatedAt int64
	SentAt    int64
}

// PutOutbox records a pending notification (idempotent by ID).
func (s *Store) PutOutbox(ctx context.Context, it OutboxItem) error {
	if it.CreatedAt == 0 {
		it.CreatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO outbox(id, agent_id, source, kind, body, call_id, dedup_key, created_at)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING`,
		it.ID, it.AgentID, it.Source, it.Kind, it.Body, it.CallID, it.DedupKey, it.CreatedAt)
	return err
}

// UnsentOutbox lists pending notifications in insertion order.
func (s *Store) UnsentOutbox(ctx context.Context, limit int) ([]OutboxItem, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, agent_id, source, kind, body, call_id, dedup_key, created_at FROM outbox WHERE sent_at=0 ORDER BY created_at, id LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OutboxItem
	for rows.Next() {
		var it OutboxItem
		if err := rows.Scan(&it.ID, &it.AgentID, &it.Source, &it.Kind, &it.Body, &it.CallID, &it.DedupKey, &it.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// MarkOutboxSent marks one outbox item as published.
func (s *Store) MarkOutboxSent(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE outbox SET sent_at=? WHERE id=?`, time.Now().UnixMilli(), id)
	return err
}

// FinishInvocationAndOutbox finishes an invocation and records its pending
// notification atomically (so a crash after the DB commit still delivers the
// result on the next boot via the outbox).
func (s *Store) FinishInvocationAndOutbox(ctx context.Context, callID, status string, result, errJSON []byte, it OutboxItem) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	var r, e any
	if result != nil {
		r = string(result)
	}
	if errJSON != nil {
		e = string(errJSON)
	}
	res, err := tx.ExecContext(ctx, `UPDATE invocations SET status=?, result=?, error=?, updated_at=CURRENT_TIMESTAMP
		WHERE call_id=? AND status IN ('pending','accepted')`, status, r, e, callID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return false, nil
	}
	if it.CreatedAt == 0 {
		it.CreatedAt = time.Now().UnixMilli()
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO outbox(id, agent_id, source, kind, body, call_id, dedup_key, created_at)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING`,
		it.ID, it.AgentID, it.Source, it.Kind, it.Body, it.CallID, it.DedupKey, it.CreatedAt); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// OutboxForCallID builds the canonical outbox id for an invocation result.
func OutboxResultID(callID string) string { return "result:" + callID }

// ExpireClaimForTest forces a claim's expiry into the past (tests only).
func (s *Store) ExpireClaimForTest(ctx context.Context, agentID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET claim_expires_at=1 WHERE id=?`, agentID)
	return err
}

// ExecForTest runs a raw SQL statement (tests only).
func (s *Store) ExecForTest(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, q, args...)
}

// QueryRowForTest scans a single-row raw SQL query (tests only).
func (s *Store) QueryRowForTest(ctx context.Context, q string, dest ...any) error {
	return s.db.QueryRowContext(ctx, q).Scan(dest...)
}
