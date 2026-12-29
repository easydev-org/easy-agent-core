package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Message-chain operations ported from the legacy store: a prev_id linked list
// of messages per agent with a single tip pointer. Fork is O(1) (a new agent
// row sharing the same tip; messages are never copied) and undo/withdraw just
// moves the tip backwards (abandoned rows stay in the table, unreachable).

// ensureTipColumn adds agents.tip_id on databases created before the chain
// model existed (and backfills it from the newest message by seq).
func (s *Store) ensureTipColumn(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `PRAGMA table_info(agents)`)
	if err != nil {
		return err
	}
	has := false
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull int
		var dflt sql.NullString
		var pk int
		if rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk) == nil && name == "tip_id" {
			has = true
		}
	}
	rows.Close()
	if !has {
		if _, err := s.db.ExecContext(ctx, `ALTER TABLE agents ADD COLUMN tip_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	// context_limit column (databases created before the context-limit column)
	crows, cerr := s.db.QueryContext(ctx, `PRAGMA table_info(agents)`)
	if cerr == nil {
		hasCtx := false
		for crows.Next() {
			var cid, notnull, pk int
			var name, typ string
			var dflt sql.NullString
			if crows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk) == nil && name == "context_limit" {
				hasCtx = true
			}
		}
		crows.Close()
		if !hasCtx {
			if _, err := s.db.ExecContext(ctx, `ALTER TABLE agents ADD COLUMN context_limit INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
		}
	}
	// language column (working language: zh/en)
	lrows, lerr := s.db.QueryContext(ctx, `PRAGMA table_info(agents)`)
	if lerr == nil {
		hasLang := false
		for lrows.Next() {
			var cid, notnull, pk int
			var name, typ string
			var dflt sql.NullString
			if lrows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk) == nil && name == "language" {
				hasLang = true
			}
		}
		lrows.Close()
		if !hasLang {
			if _, err := s.db.ExecContext(ctx, `ALTER TABLE agents ADD COLUMN language TEXT NOT NULL DEFAULT 'en'`); err != nil {
				return err
			}
		}
	}
	// todo / report bookkeeping columns (older databases)
	addCol := func(col, ddl string) error {
		r, e := s.db.QueryContext(ctx, `PRAGMA table_info(agents)`)
		if e != nil {
			return nil
		}
		has := false
		for r.Next() {
			var cid, notnull, pk int
			var name, typ string
			var dflt sql.NullString
			if r.Scan(&cid, &name, &typ, &notnull, &dflt, &pk) == nil && name == col {
				has = true
			}
		}
		r.Close()
		if !has {
			_, e = s.db.ExecContext(ctx, ddl)
			return e
		}
		return nil
	}
	for _, c := range []struct{ col, ddl string }{
		{"todo_updated_at", `ALTER TABLE agents ADD COLUMN todo_updated_at TEXT NOT NULL DEFAULT ''`},
		{"todo_token_mark", `ALTER TABLE agents ADD COLUMN todo_token_mark INTEGER NOT NULL DEFAULT 0`},
		{"last_report_at", `ALTER TABLE agents ADD COLUMN last_report_at TEXT NOT NULL DEFAULT ''`},
		{"claim_at", `ALTER TABLE agents ADD COLUMN claim_at INTEGER NOT NULL DEFAULT 0`},
		{"claim_owner", `ALTER TABLE agents ADD COLUMN claim_owner TEXT NOT NULL DEFAULT ''`},
		{"claim_expires_at", `ALTER TABLE agents ADD COLUMN claim_expires_at INTEGER NOT NULL DEFAULT 0`},
		{"resume_attempts", `ALTER TABLE agents ADD COLUMN resume_attempts INTEGER NOT NULL DEFAULT 0`},
		{"event_seq", `ALTER TABLE agents ADD COLUMN event_seq INTEGER NOT NULL DEFAULT 0`},
		{"projected_seq", `ALTER TABLE agents ADD COLUMN projected_seq INTEGER NOT NULL DEFAULT 0`},
	} {
		if err := addCol(c.col, c.ddl); err != nil {
			return err
		}
	}
	// Event log is the source of truth: databases created before agent_events
	// have messages/reports/usage with no events. Backfill projected_seq to
	// event_seq (0) so the projector treats the legacy rows as already applied;
	// new mutations append events from seq 1. (No synthetic backfill events:
	// the existing rows are preserved as the initial projection.)
	_, _ = s.db.ExecContext(ctx, `UPDATE agents SET event_seq=0, projected_seq=0 WHERE event_seq=0 AND projected_seq=0`)
	// Backfill: agents without a tip point at their newest message.
	_, _ = s.db.ExecContext(ctx, `UPDATE agents SET tip_id = COALESCE(
		(SELECT id FROM agent_messages m WHERE m.agent_id = agents.id ORDER BY m.seq DESC LIMIT 1), '')
		WHERE (tip_id IS NULL OR tip_id = '')`)
	return nil
}

// AgentTip returns the agent's chain tip ("" when the chain is empty).
func (s *Store) AgentTip(ctx context.Context, agentID string) (string, error) {
	var tip sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT tip_id FROM agents WHERE id=?`, agentID).Scan(&tip)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	return tip.String, nil
}

// SetTip moves the chain tip without creating a message (undo/withdraw/fork).
func (s *Store) SetTip(ctx context.Context, agentID, tipID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET tip_id=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, tipID, agentID)
	return err
}

// AppendTip advances the chain tip to messageID (after inserting a message).
func (s *Store) AppendTip(ctx context.Context, agentID, messageID string) error {
	return s.SetTip(ctx, agentID, messageID)
}

// InsertMessage inserts one message with an explicit id, hanging off prevID
// ("" = root, seq 1). seq is derived from the predecessor in the same
// transaction (prev.seq+1), so a fork shares the prefix and continues with its
// own numbering. Returns created=false for an idempotent retry (same id).
func (s *Store) InsertMessage(ctx context.Context, m Message) (Message, bool, error) {
	if m.ID == "" {
		m.ID = fmt.Sprintf("m_%d", time.Now().UnixNano())
	}
	if len(m.Content) == 0 {
		m.Content = json.RawMessage(`{}`)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return m, false, err
	}
	defer func() { _ = tx.Rollback() }()
	seq := int64(1)
	if m.PrevID != "" {
		var pseq int64
		err := tx.QueryRowContext(ctx, `SELECT seq FROM agent_messages WHERE id=?`, m.PrevID).Scan(&pseq)
		if err != nil {
			return m, false, fmt.Errorf("insert message %s: predecessor %s: %w", m.ID, m.PrevID, err)
		}
		seq = pseq + 1
	}
	res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO agent_messages(id,agent_id,seq,prev_id,role,content) VALUES(?,?,?,?,?,?)`,
		m.ID, m.AgentID, seq, m.PrevID, m.Role, string(m.Content))
	if err != nil {
		return m, false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return m, false, nil // id already exists (idempotent)
	}
	m.Seq = seq
	if err := tx.Commit(); err != nil {
		return m, false, err
	}
	return m, true, nil
}

// Chain walks the prev_id chain backwards from tipID (or from before's
// predecessor), newest→oldest, up to limit, then returns oldest-first.
func (s *Store) Chain(ctx context.Context, agentID, tipID string, limit int, before string) ([]Message, error) {
	cursor := tipID
	if before != "" {
		m, err := s.getMessageByID(ctx, agentID, before)
		if err != nil {
			return nil, err
		}
		if m == nil {
			return nil, nil
		}
		cursor = m.PrevID
	}
	if cursor == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 1_000_000
	}
	rows, err := s.db.QueryContext(ctx, `
		WITH RECURSIVE walk(id, agent_id, seq, prev_id, role, content, depth) AS (
			SELECT id, agent_id, seq, prev_id, role, content, 0 FROM agent_messages WHERE id=?
			UNION ALL
			SELECT m.id, m.agent_id, m.seq, m.prev_id, m.role, m.content, walk.depth+1
			FROM agent_messages m JOIN walk ON m.id = walk.prev_id
			WHERE walk.depth < 100000
		)
		SELECT id, agent_id, seq, prev_id, role, content FROM walk ORDER BY depth LIMIT ?`, cursor, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var rev []Message
	for rows.Next() {
		var m Message
		var content string
		if err := rows.Scan(&m.ID, &m.AgentID, &m.Seq, &m.PrevID, &m.Role, &content); err != nil {
			return nil, err
		}
		m.Content = json.RawMessage(content)
		rev = append(rev, m)
	}
	out := make([]Message, len(rev))
	for i := range rev {
		out[len(rev)-1-i] = rev[i]
	}
	return out, rows.Err()
}

func (s *Store) getMessageByID(ctx context.Context, agentID, id string) (*Message, error) {
	var m Message
	var content string
	err := s.db.QueryRowContext(ctx, `SELECT id,agent_id,seq,prev_id,role,content FROM agent_messages WHERE id=?`, id).
		Scan(&m.ID, &m.AgentID, &m.Seq, &m.PrevID, &m.Role, &content)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.Content = json.RawMessage(content)
	return &m, nil
}

// GetMessage returns one message (nil when absent).
func (s *Store) GetMessage(ctx context.Context, agentID, id string) (*Message, error) {
	return s.getMessageByID(ctx, agentID, id)
}

// ForkBase resolves the anchor a fork should start from: when the tip is a
// user prompt, the fork anchors at its parent so the child does not inherit
// that instruction; otherwise the fork starts at the tip itself.
func (s *Store) ForkBase(ctx context.Context, agentID, tipID string) (string, error) {
	if tipID == "" {
		return "", nil
	}
	m, err := s.getMessageByID(ctx, agentID, tipID)
	if err != nil || m == nil {
		return "", err
	}
	if m.Role == "user" {
		return m.PrevID, nil
	}
	return tipID, nil
}

// IsInChain reports whether target lies on the chain ending at tip.
func (s *Store) IsInChain(ctx context.Context, agentID, tipID, targetID string) (bool, error) {
	if tipID == targetID {
		return true, nil
	}
	if tipID == "" {
		return false, nil
	}
	var one int
	err := s.db.QueryRowContext(ctx, `
		WITH RECURSIVE walk(id, prev_id, depth) AS (
			SELECT id, prev_id, 0 FROM agent_messages WHERE id=?
			UNION ALL
			SELECT m.id, m.prev_id, walk.depth+1 FROM agent_messages m JOIN walk ON m.id = walk.prev_id
			WHERE walk.depth < 100000
		)
		SELECT 1 FROM walk WHERE id=? LIMIT 1`, tipID, targetID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
