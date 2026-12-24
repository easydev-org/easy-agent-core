package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Watcher is a goal attached to an agent. When the agent would go idle (and
// has no in-flight invokes), an active watcher asks the agent to run the
// dedicated goal-check tool before it may stop. A "done" verdict marks the
// watcher achieved and removes it; "not_done" keeps the agent working.
type Watcher struct {
	ID          string `json:"id"`
	AgentID     string `json:"agent_id"`
	Goal        string `json:"goal"`
	Status      string `json:"status"` // active|achieved|exhausted|disabled
	Attempts    int    `json:"attempts"`
	MaxRechecks int    `json:"max_rechecks"`
	LastVerdict string `json:"last_verdict,omitempty"`
	LastReason  string `json:"last_reason,omitempty"`
	Missing     string `json:"missing,omitempty"`
	CreatedAt   string `json:"created_at,omitempty"`
	UpdatedAt   string `json:"updated_at,omitempty"`
}

const watcherSchema = `
CREATE TABLE IF NOT EXISTS watchers (
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  goal TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  attempts INTEGER NOT NULL DEFAULT 0,
  max_rechecks INTEGER NOT NULL DEFAULT 10,
  last_verdict TEXT NOT NULL DEFAULT '',
  last_reason TEXT NOT NULL DEFAULT '',
  missing TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS watchers_agent ON watchers(agent_id, status);
CREATE TABLE IF NOT EXISTS agent_usage (
  agent_id TEXT PRIMARY KEY,
  input_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
`

// CreateWatcher attaches a goal watcher to an agent.
func (s *Store) CreateWatcher(ctx context.Context, w Watcher) (Watcher, error) {
	if w.ID == "" {
		w.ID = fmt.Sprintf("w_%d", time.Now().UnixNano())
	}
	if w.Status == "" {
		w.Status = "active"
	}
	if w.MaxRechecks <= 0 {
		w.MaxRechecks = 10
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO watchers(id,agent_id,goal,status,attempts,max_rechecks) VALUES(?,?,?,?,?,?)`,
		w.ID, w.AgentID, w.Goal, w.Status, w.Attempts, w.MaxRechecks)
	if err != nil {
		return w, err
	}
	return s.GetWatcher(ctx, w.ID)
}

func (s *Store) GetWatcher(ctx context.Context, id string) (Watcher, error) {
	var w Watcher
	err := s.db.QueryRowContext(ctx, `SELECT id,agent_id,goal,status,attempts,max_rechecks,last_verdict,last_reason,missing,created_at,updated_at FROM watchers WHERE id=?`, id).
		Scan(&w.ID, &w.AgentID, &w.Goal, &w.Status, &w.Attempts, &w.MaxRechecks, &w.LastVerdict, &w.LastReason, &w.Missing, &w.CreatedAt, &w.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (s *Store) ListWatchers(ctx context.Context, agentID, status string) ([]Watcher, error) {
	q := `SELECT id,agent_id,goal,status,attempts,max_rechecks,last_verdict,last_reason,missing,created_at,updated_at FROM watchers WHERE (?='' OR agent_id=?) AND (?='' OR status=?) ORDER BY created_at, id`
	rows, err := s.db.QueryContext(ctx, q, agentID, agentID, status, status)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Watcher
	for rows.Next() {
		var w Watcher
		if err := rows.Scan(&w.ID, &w.AgentID, &w.Goal, &w.Status, &w.Attempts, &w.MaxRechecks, &w.LastVerdict, &w.LastReason, &w.Missing, &w.CreatedAt, &w.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// ActiveWatchers returns the agent's active goal watchers (oldest first).
func (s *Store) ActiveWatchers(ctx context.Context, agentID string) ([]Watcher, error) {
	return s.ListWatchers(ctx, agentID, "active")
}

// UpdateWatcherVerdict records one goal-check outcome.
func (s *Store) UpdateWatcherVerdict(ctx context.Context, id string, attempts int, verdict, reason, missing string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE watchers SET attempts=?, last_verdict=?, last_reason=?, missing=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`,
		attempts, verdict, reason, missing, id)
	return err
}

// SetWatcherStatus changes a watcher's status (achieved/exhausted/disabled/active).
func (s *Store) SetWatcherStatus(ctx context.Context, id, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE watchers SET status=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, status, id)
	return err
}

// DeleteWatcher removes a watcher.
func (s *Store) DeleteWatcher(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM watchers WHERE id=?`, id)
	return err
}

// InFlightInvocations counts resource invocations that were accepted but have
// not produced their real result yet. An agent with in-flight invocations is
// "waiting", not idle (and must not trigger watchers/reminders).
func (s *Store) InFlightInvocations(ctx context.Context, agentID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM invocations WHERE agent_id=? AND status IN ('pending','accepted','sent')`, agentID).Scan(&n)
	return n, err
}

// AddUsage accumulates LLM token usage for the agent.
func (s *Store) AddUsage(ctx context.Context, agentID string, input, output int64) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO agent_usage(agent_id,input_tokens,output_tokens) VALUES(?,?,?)
		ON CONFLICT(agent_id) DO UPDATE SET input_tokens=input_tokens+excluded.input_tokens, output_tokens=output_tokens+excluded.output_tokens, updated_at=CURRENT_TIMESTAMP`,
		agentID, input, output)
	return err
}

// Usage returns the cumulative input/output tokens for the agent.
func (s *Store) Usage(ctx context.Context, agentID string) (int64, int64, error) {
	var in, out int64
	err := s.db.QueryRowContext(ctx, `SELECT input_tokens,output_tokens FROM agent_usage WHERE agent_id=?`, agentID).Scan(&in, &out)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	return in, out, err
}

// AgentMarkers returns the todo/report bookkeeping timestamps and token mark.
type AgentMarkers struct {
	TodoUpdatedAt string
	TodoTokenMark int64
	LastReportAt  string
}

func (s *Store) GetAgentMarkers(ctx context.Context, agentID string) (AgentMarkers, error) {
	var m AgentMarkers
	err := s.db.QueryRowContext(ctx, `SELECT todo_updated_at,todo_token_mark,last_report_at FROM agents WHERE id=?`, agentID).
		Scan(&m.TodoUpdatedAt, &m.TodoTokenMark, &m.LastReportAt)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	return m, err
}

func (s *Store) SetTodoUpdated(ctx context.Context, agentID string, tokens int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET todo_updated_at=CURRENT_TIMESTAMP, todo_token_mark=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, tokens, agentID)
	return err
}

func (s *Store) SetLastReportAt(ctx context.Context, agentID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET last_report_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP WHERE id=?`, agentID)
	return err
}

// DBExecForTest runs a raw statement (tests only).
func (s *Store) DBExecForTest(ctx context.Context, q string, args ...any) (int64, error) {
	r, err := s.db.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	n, _ := r.RowsAffected()
	return n, nil
}
