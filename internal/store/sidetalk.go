package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Sidetalk is an isolated side-channel question about an agent's work. It
// reuses the agent's message chain (up to the snapshot tip) as context but is
// NOT an agent: no mailbox, no grants, no tools except report; nothing it
// writes touches the agent's chain, state or plan.
type Sidetalk struct {
	ID        string          `json:"id"`
	AgentID   string          `json:"agent_id"`
	Question  string          `json:"question"`
	Requester string          `json:"requester,omitempty"`
	Model     string          `json:"model"`
	ForkTip   string          `json:"fork_tip"`
	Status    string          `json:"status"` // running|done|failed
	Report    string          `json:"report,omitempty"`
	Error     string          `json:"error,omitempty"`
	Steps     int             `json:"steps"`
	Messages  json.RawMessage `json:"messages,omitempty"` // sidetalk's own steps (audit)
	CreatedAt string          `json:"created_at,omitempty"`
	UpdatedAt string          `json:"updated_at,omitempty"`
}

const sidetalkSchema = `
CREATE TABLE IF NOT EXISTS sidetalks (
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  question TEXT NOT NULL,
  requester TEXT NOT NULL DEFAULT '',
  model TEXT NOT NULL DEFAULT '',
  fork_tip TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'running',
  report TEXT NOT NULL DEFAULT '',
  error TEXT NOT NULL DEFAULT '',
  steps INTEGER NOT NULL DEFAULT 0,
  messages TEXT NOT NULL DEFAULT '[]',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS sidetalks_agent ON sidetalks(agent_id, created_at);
`

func (s *Store) CreateSidetalk(ctx context.Context, st Sidetalk) (Sidetalk, error) {
	if st.ID == "" {
		st.ID = fmt.Sprintf("st_%d", time.Now().UnixNano())
	}
	if st.Status == "" {
		st.Status = "running"
	}
	if len(st.Messages) == 0 {
		st.Messages = json.RawMessage(`[]`)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO sidetalks(id,agent_id,question,requester,model,fork_tip,status,report,error,steps,messages)
		VALUES(?,?,?,?,?,?,?,?,?,?,?)`, st.ID, st.AgentID, st.Question, st.Requester, st.Model, st.ForkTip, st.Status, st.Report, st.Error, st.Steps, string(st.Messages))
	if err != nil {
		return st, err
	}
	return s.GetSidetalk(ctx, st.ID)
}

func (s *Store) GetSidetalk(ctx context.Context, id string) (Sidetalk, error) {
	var st Sidetalk
	var msgs string
	err := s.db.QueryRowContext(ctx, `SELECT id,agent_id,question,requester,model,fork_tip,status,report,error,steps,messages,created_at,updated_at FROM sidetalks WHERE id=?`, id).
		Scan(&st.ID, &st.AgentID, &st.Question, &st.Requester, &st.Model, &st.ForkTip, &st.Status, &st.Report, &st.Error, &st.Steps, &msgs, &st.CreatedAt, &st.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return st, ErrNotFound
	}
	if err != nil {
		return st, err
	}
	st.Messages = json.RawMessage(msgs)
	return st, nil
}

func (s *Store) ListSidetalks(ctx context.Context, agentID string) ([]Sidetalk, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,agent_id,question,requester,model,fork_tip,status,report,error,steps,messages,created_at,updated_at FROM sidetalks WHERE agent_id=? ORDER BY created_at, id`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Sidetalk
	for rows.Next() {
		var st Sidetalk
		var msgs string
		if err := rows.Scan(&st.ID, &st.AgentID, &st.Question, &st.Requester, &st.Model, &st.ForkTip, &st.Status, &st.Report, &st.Error, &st.Steps, &msgs, &st.CreatedAt, &st.UpdatedAt); err != nil {
			return nil, err
		}
		st.Messages = json.RawMessage(msgs)
		out = append(out, st)
	}
	return out, rows.Err()
}

func (s *Store) UpdateSidetalk(ctx context.Context, id, status, report, errStr string, steps int, messages json.RawMessage) error {
	if len(messages) == 0 {
		messages = json.RawMessage(`[]`)
	}
	_, err := s.db.ExecContext(ctx, `UPDATE sidetalks SET status=?, report=?, error=?, steps=?, messages=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`,
		status, report, errStr, steps, string(messages), id)
	return err
}
