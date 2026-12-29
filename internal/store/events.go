package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event-sourced session state.
//
// agent_events is the SINGLE SOURCE OF TRUTH for an agent's conversation
// state. Everything else (agent_messages + agents.tip_id, reports, agent_usage)
// is a PROJECTION rebuilt from the event log in seq order. Every mutation
// appends an event and then projects pending events; the projector is
// idempotent (events are applied once, tracked by agents.projected_seq), so a
// crash between append and projection, or a crash mid-projection, is repaired
// by re-projecting from projected_seq+1 (also at boot for every agent).
//
// Event types (the minimal durable set; ~13 events covering the subset of
// opencode's 49 durable session events that this product actually has):
//
//	message.appended   {id, prev_id, role, content}   append a message node, advance tip
//	tip.set            {tip_id}                       move the chain tip (undo/fork)
//	report.added       {id, body}                     add a report row
//	usage.added        {input, output}                accumulate token usage
//	synthetic          {id, prev_id, text, content}   system-injected message (restart/reminders)
//	execution.started  {run_id}                       turn started
//	execution.ended    {run_id, reason, activity, error}  turn finished
//	step.started       {step_id, message_id, run_id, step_index}  one model step began
//	step.ended         {step_id, message_id, finish_reason, input, output}  step finished
//	tool.called        {call_id, step_id, message_id, name, args}  tool call began
//	tool.result        {call_id, step_id, message_id, name, content, status}  tool result
//	compacted          {id, reason, tail_from, folded_count, folded_tokens, body}
//	todo.set           {todos, plan}                  replace the todo list
//
// No LISTEN/NOTIFY, no triggers, no views, no RETURNING.

const (
	EvMessageAppended  = "message.appended"
	EvTipSet           = "tip.set"
	EvReportAdded      = "report.added"
	EvUsageAdded       = "usage.added"
	EvSynthetic        = "synthetic"
	EvExecutionStarted = "execution.started"
	EvExecutionEnded   = "execution.ended"
	EvStepStarted      = "step.started"
	EvStepEnded        = "step.ended"
	EvToolCalled       = "tool.called"
	EvToolResult       = "tool.result"
	EvCompacted        = "compacted"
	EvTodoSet          = "todo.set"
)

// Event is one row of the append-only session event log.
type Event struct {
	AgentID string          `json:"agent_id"`
	Seq     int64           `json:"seq"`
	Type    string          `json:"type"`
	Data    json.RawMessage `json:"data"`
}

// EventListener is notified after a durable event commits (live fan-out for
// the streaming UI protocol). It must not block.
type EventListener func(agentID string, ev Event)

// SetEventListener installs the live notification callback for appended
// durable events. The event log in the DB remains the source of truth; the
// callback is only a hint that new events exist (a missed notification is
// repaired by replaying from agent_events).
func (s *Store) SetEventListener(fn EventListener) {
	s.listenerMu.Lock()
	s.listener = fn
	s.listenerMu.Unlock()
}

func (s *Store) notifyEvent(agentID string, ev Event) {
	s.listenerMu.RLock()
	fn := s.listener
	s.listenerMu.RUnlock()
	if fn != nil {
		fn(agentID, ev)
	}
}

// AppendEvent appends one event to the agent's log (assigning the next seq in
// the same transaction) WITHOUT projecting it. Callers normally use
// AppendEventAndProject.
func (s *Store) AppendEvent(ctx context.Context, agentID, typ string, data any) (int64, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	var seq int64
	err = tx.QueryRowContext(ctx, `SELECT event_seq FROM agents WHERE id=?`, agentID).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	seq++
	if _, err := tx.ExecContext(ctx, `INSERT INTO agent_events(agent_id, seq, type, data, created_at) VALUES(?,?,?,?,?)`,
		agentID, seq, typ, string(raw), time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE agents SET event_seq=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, seq, agentID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	s.notifyEvent(agentID, Event{AgentID: agentID, Seq: seq, Type: typ, Data: raw})
	return seq, nil
}

// AppendEventAndProject appends an event and projects pending events.
func (s *Store) AppendEventAndProject(ctx context.Context, agentID, typ string, data any) (int64, error) {
	seq, err := s.AppendEvent(ctx, agentID, typ, data)
	if err != nil {
		return 0, err
	}
	if _, err := s.ProjectPending(ctx, agentID); err != nil {
		return seq, err
	}
	return seq, nil
}

// Events reads the event log for an agent from sinceSeq (exclusive), in order.
func (s *Store) Events(ctx context.Context, agentID string, sinceSeq int64, limit int) ([]Event, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.db.QueryContext(ctx, `SELECT agent_id, seq, type, data FROM agent_events WHERE agent_id=? AND seq>? ORDER BY seq LIMIT ?`, agentID, sinceSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var data string
		if err := rows.Scan(&e.AgentID, &e.Seq, &e.Type, &data); err != nil {
			return nil, err
		}
		e.Data = json.RawMessage(data)
		out = append(out, e)
	}
	return out, rows.Err()
}

// ProjectPending applies all events with seq > agents.projected_seq to the
// projection tables, advancing projected_seq in the same transaction as each
// applied event (so a crash mid-projection replays from the last applied seq).
// Returns the number of events applied.
func (s *Store) ProjectPending(ctx context.Context, agentID string) (int, error) {
	applied := 0
	for {
		n, err := s.projectBatch(ctx, agentID, 200)
		if err != nil {
			return applied, err
		}
		applied += n
		if n < 200 {
			return applied, nil
		}
	}
}

func (s *Store) projectBatch(ctx context.Context, agentID string, limit int) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	var projected int64
	if err := tx.QueryRowContext(ctx, `SELECT projected_seq FROM agents WHERE id=?`, agentID).Scan(&projected); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT seq, type, data FROM agent_events WHERE agent_id=? AND seq>? ORDER BY seq LIMIT ?`, agentID, projected, limit)
	if err != nil {
		return 0, err
	}
	type ev struct {
		seq  int64
		typ  string
		data string
	}
	var evs []ev
	for rows.Next() {
		var e ev
		if err := rows.Scan(&e.seq, &e.typ, &e.data); err != nil {
			rows.Close()
			return 0, err
		}
		evs = append(evs, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, e := range evs {
		if err := applyEventTx(ctx, tx, agentID, e.typ, e.data); err != nil {
			return 0, fmt.Errorf("project event %s seq %d: %w", e.typ, e.seq, err)
		}
		projected = e.seq
	}
	if len(evs) > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE agents SET projected_seq=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, projected, agentID); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(evs), nil
}

// applyEventTx applies one event to the projection tables (idempotent: safe to
// replay from the last projected_seq after a crash).
func applyEventTx(ctx context.Context, tx *sql.Tx, agentID, typ, data string) error {
	switch typ {
	case EvMessageAppended:
		var p struct {
			ID      string          `json:"id"`
			PrevID  string          `json:"prev_id"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if p.ID == "" {
			return errors.New("message.appended without id")
		}
		prev := p.PrevID
		if prev == "" {
			if err := tx.QueryRowContext(ctx, `SELECT tip_id FROM agents WHERE id=?`, agentID).Scan(&prev); err != nil {
				return err
			}
		}
		seq := int64(1)
		if prev != "" {
			var pseq int64
			if err := tx.QueryRowContext(ctx, `SELECT seq FROM agent_messages WHERE id=?`, prev).Scan(&pseq); err != nil {
				return fmt.Errorf("predecessor %s: %w", prev, err)
			}
			seq = pseq + 1
		}
		content := string(p.Content)
		if content == "" {
			content = "{}"
		}
		res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO agent_messages(id, agent_id, seq, prev_id, role, content) VALUES(?,?,?,?,?,?)`,
			p.ID, agentID, seq, prev, p.Role, content)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			// Only advance the tip when the message was actually appended (a
			// replayed event whose row already exists does not move the tip).
			if _, err := tx.ExecContext(ctx, `UPDATE agents SET tip_id=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, p.ID, agentID); err != nil {
				return err
			}
		}
	case EvTipSet:
		var p struct {
			TipID string `json:"tip_id"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE agents SET tip_id=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, p.TipID, agentID); err != nil {
			return err
		}
	case EvReportAdded:
		var p struct {
			ID   string          `json:"id"`
			Body json.RawMessage `json:"body"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		body := string(p.Body)
		if body == "" {
			body = "{}"
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO reports(id, agent_id, body) VALUES(?,?,?)`, p.ID, agentID, body); err != nil {
			return err
		}
	case EvUsageAdded:
		var p struct {
			Input  int64 `json:"input"`
			Output int64 `json:"output"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO agent_usage(agent_id, input_tokens, output_tokens) VALUES(?,?,?)
			ON CONFLICT (agent_id) DO UPDATE SET input_tokens=input_tokens+excluded.input_tokens, output_tokens=output_tokens+excluded.output_tokens, updated_at=CURRENT_TIMESTAMP`,
			agentID, p.Input, p.Output); err != nil {
			return err
		}
	case EvSynthetic:
		var p struct {
			ID      string          `json:"id"`
			PrevID  string          `json:"prev_id"`
			Content json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if p.ID == "" {
			return errors.New("synthetic without id")
		}
		prev := p.PrevID
		if prev == "" {
			if err := tx.QueryRowContext(ctx, `SELECT tip_id FROM agents WHERE id=?`, agentID).Scan(&prev); err != nil {
				return err
			}
		}
		seq := int64(1)
		if prev != "" {
			var pseq int64
			if err := tx.QueryRowContext(ctx, `SELECT seq FROM agent_messages WHERE id=?`, prev).Scan(&pseq); err != nil {
				return fmt.Errorf("predecessor %s: %w", prev, err)
			}
			seq = pseq + 1
		}
		content := string(p.Content)
		if content == "" {
			content = "{}"
		}
		res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO agent_messages(id, agent_id, seq, prev_id, role, content) VALUES(?,?,?,?,?,?)`,
			p.ID, agentID, seq, prev, "system", content)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE agents SET tip_id=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, p.ID, agentID); err != nil {
				return err
			}
		}
	case EvExecutionStarted:
		var p struct {
			RunID string `json:"run_id"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO agent_executions(agent_id, run_id, status) VALUES(?,?,?)
			ON CONFLICT(agent_id, run_id) DO UPDATE SET status='running'`, agentID, p.RunID, "running"); err != nil {
			return err
		}
	case EvExecutionEnded:
		var p struct {
			RunID    string `json:"run_id"`
			Reason   string `json:"reason"`
			Activity string `json:"activity"`
			Error    string `json:"error"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO agent_executions(agent_id, run_id, status, reason, error, ended_at)
			VALUES(?,?,?,?,?,CURRENT_TIMESTAMP)
			ON CONFLICT(agent_id, run_id) DO UPDATE SET status='ended', reason=excluded.reason, error=excluded.error, ended_at=CURRENT_TIMESTAMP`,
			agentID, p.RunID, "ended", p.Reason, p.Error); err != nil {
			return err
		}
		if p.Activity != "" {
			if _, err := tx.ExecContext(ctx, `UPDATE agents SET activity=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, p.Activity, agentID); err != nil {
				return err
			}
		}
	case EvStepStarted:
		var p struct {
			StepID    string `json:"step_id"`
			MessageID string `json:"message_id"`
			RunID     string `json:"run_id"`
			StepIndex int    `json:"step_index"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO agent_steps(agent_id, step_id, message_id, run_id, step_index, status)
			VALUES(?,?,?,?,?,?)
			ON CONFLICT(agent_id, step_id) DO UPDATE SET message_id=excluded.message_id, status='running', updated_at=CURRENT_TIMESTAMP`,
			agentID, p.StepID, p.MessageID, p.RunID, p.StepIndex, "running"); err != nil {
			return err
		}
	case EvStepEnded:
		var p struct {
			StepID       string `json:"step_id"`
			MessageID    string `json:"message_id"`
			FinishReason string `json:"finish_reason"`
			Input        int64  `json:"input"`
			Output       int64  `json:"output"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE agent_steps SET status='ended', finish_reason=?, input_tokens=?, output_tokens=?, updated_at=CURRENT_TIMESTAMP
			WHERE agent_id=? AND step_id=?`, p.FinishReason, p.Input, p.Output, agentID, p.StepID); err != nil {
			return err
		}
	case EvToolCalled:
		var p struct {
			CallID    string `json:"call_id"`
			StepID    string `json:"step_id"`
			MessageID string `json:"message_id"`
			Name      string `json:"name"`
			Args      string `json:"args"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO agent_tool_calls(agent_id, call_id, step_id, message_id, name, args, status)
			VALUES(?,?,?,?,?,?,?)
			ON CONFLICT(agent_id, call_id) DO UPDATE SET name=excluded.name, args=excluded.args, status='called', updated_at=CURRENT_TIMESTAMP`,
			agentID, p.CallID, p.StepID, p.MessageID, p.Name, p.Args, "called"); err != nil {
			return err
		}
	case EvToolResult:
		var p struct {
			CallID    string `json:"call_id"`
			StepID    string `json:"step_id"`
			MessageID string `json:"message_id"`
			Name      string `json:"name"`
			Content   string `json:"content"`
			Status    string `json:"status"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE agent_tool_calls SET status=?, content=?, updated_at=CURRENT_TIMESTAMP
			WHERE agent_id=? AND call_id=?`, p.Status, p.Content, agentID, p.CallID); err != nil {
			return err
		}
	case EvCompacted:
		var p struct {
			ID     string          `json:"id"`
			Body   json.RawMessage `json:"body"`
			PrevID string          `json:"prev_id"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if p.ID == "" {
			return errors.New("compacted without id")
		}
		prev := p.PrevID
		if prev == "" {
			if err := tx.QueryRowContext(ctx, `SELECT tip_id FROM agents WHERE id=?`, agentID).Scan(&prev); err != nil {
				return err
			}
		}
		seq := int64(1)
		if prev != "" {
			var pseq int64
			if err := tx.QueryRowContext(ctx, `SELECT seq FROM agent_messages WHERE id=?`, prev).Scan(&pseq); err != nil {
				return fmt.Errorf("predecessor %s: %w", prev, err)
			}
			seq = pseq + 1
		}
		body := string(p.Body)
		if body == "" {
			body = "{}"
		}
		res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO agent_messages(id, agent_id, seq, prev_id, role, content) VALUES(?,?,?,?,?,?)`,
			p.ID, agentID, seq, prev, "compaction", body)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE agents SET tip_id=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, p.ID, agentID); err != nil {
				return err
			}
		}
	case EvTodoSet:
		var p struct {
			Plan string `json:"plan"`
		}
		if err := json.Unmarshal([]byte(data), &p); err != nil {
			return err
		}
		if p.Plan == "" {
			p.Plan = "{}"
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO plans(agent_id,plan) VALUES(?,?)
			ON CONFLICT (agent_id) DO UPDATE SET plan=excluded.plan, updated_at=CURRENT_TIMESTAMP`, agentID, p.Plan); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown event type %q", typ)
	}
	return nil
}

// ProjectAllPending projects every agent that has unprojected events (boot
// catch-up: repairs a crash between event append and projection, or a crash
// mid-projection).
func (s *Store) ProjectAllPending(ctx context.Context) (int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM agents WHERE projected_seq < event_seq ORDER BY id`)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	total := 0
	for _, id := range ids {
		n, err := s.ProjectPending(ctx, id)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// EventCount returns (event_seq, projected_seq) for an agent.
func (s *Store) EventCount(ctx context.Context, agentID string) (int64, int64, error) {
	var ev, pr int64
	err := s.db.QueryRowContext(ctx, `SELECT event_seq, projected_seq FROM agents WHERE id=?`, agentID).Scan(&ev, &pr)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, ErrNotFound
	}
	return ev, pr, err
}

// EventSeqForMessage finds the event-log seq of the message.appended event that
// created msgID (0 when not found). Used as the SSE resume fallback for a page
// refresh that only holds a message id.
func (s *Store) EventSeqForMessage(ctx context.Context, agentID, msgID string) (int64, error) {
	if msgID == "" {
		return 0, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT seq, data FROM agent_events WHERE agent_id=? AND type IN (?,?) ORDER BY seq`, agentID, EvMessageAppended, EvSynthetic)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var seq int64
		var data string
		if err := rows.Scan(&seq, &data); err != nil {
			return 0, err
		}
		var p struct {
			ID string `json:"id"`
		}
		if json.Unmarshal([]byte(data), &p) == nil && p.ID == msgID {
			return seq, nil
		}
	}
	return 0, rows.Err()
}
