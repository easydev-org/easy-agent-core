// Package store is the embedded (development) persistence layer: pure-Go
// SQLite via modernc.org/sqlite (CGO disabled). One file, zero external DB.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB

	listenerMu sync.RWMutex
	listener   EventListener
}

// Open opens the SQLite database. dsn is a file path or a modernc sqlite DSN.
func Open(ctx context.Context, dsn string) (*Store, error) {
	if dsn == "" {
		dsn = "file:easy-agent.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	}
	if !strings.HasPrefix(dsn, "file:") {
		dsn = "file:" + dsn + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// One writer: a single connection avoids SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() { _ = s.db.Close() }

func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, schema+sidetalkSchema+watcherSchema); err != nil {
		return err
	}
	return s.ensureTipColumn(ctx)
}

const schema = `
CREATE TABLE IF NOT EXISTS agents (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  model TEXT NOT NULL DEFAULT '',
  system_prompt TEXT NOT NULL DEFAULT '',
  online INTEGER NOT NULL DEFAULT 0,
  activity TEXT NOT NULL DEFAULT 'idle',
  tip_id TEXT NOT NULL DEFAULT '',
  context_limit INTEGER NOT NULL DEFAULT 0,
  language TEXT NOT NULL DEFAULT 'en',
  todo_updated_at TEXT NOT NULL DEFAULT '',
  todo_token_mark INTEGER NOT NULL DEFAULT 0,
  last_report_at TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS agent_messages (
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  seq INTEGER NOT NULL DEFAULT 0,
  prev_id TEXT NOT NULL DEFAULT '',
  role TEXT NOT NULL,
  content TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS agent_messages_agent_seq ON agent_messages(agent_id, seq);
CREATE TABLE IF NOT EXISTS invocations (
  call_id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  service_id TEXT NOT NULL,
  resource_type TEXT NOT NULL,
  resource_id TEXT NOT NULL,
  method TEXT NOT NULL,
  args TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'pending',
  result TEXT,
  error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS resource_services (
  service_id TEXT PRIMARY KEY,
  manifest TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS agent_accounts (
  agent_id TEXT NOT NULL,
  service_id TEXT NOT NULL,
  account_id TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (agent_id, service_id)
);
CREATE TABLE IF NOT EXISTS accounts (
  account_id TEXT PRIMARY KEY,
  service_id TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS accounts_service ON accounts(service_id);
CREATE TABLE IF NOT EXISTS account_resources (
  account_id TEXT NOT NULL,
  resource_type TEXT NOT NULL,
  resource_id TEXT NOT NULL,
  role TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT '',
  expires_at TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (account_id, resource_type, resource_id)
);
CREATE INDEX IF NOT EXISTS account_resources_res ON account_resources(resource_type, resource_id);
CREATE TABLE IF NOT EXISTS plans (
  agent_id TEXT PRIMARY KEY,
  plan TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS reports (
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS resource_requests (
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  resource_type TEXT NOT NULL,
  resource_id TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT '',
  ttl_seconds INTEGER NOT NULL DEFAULT 0,
  role TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'pending',
  decided_by TEXT NOT NULL DEFAULT '',
  decided_at TEXT,
  result TEXT,
  error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS agent_events (
  agent_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  type TEXT NOT NULL,
  data TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (agent_id, seq)
);
CREATE TABLE IF NOT EXISTS agent_executions (
  agent_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'running',
  reason TEXT NOT NULL DEFAULT '',
  error TEXT NOT NULL DEFAULT '',
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  ended_at TEXT,
  PRIMARY KEY (agent_id, run_id)
);
CREATE TABLE IF NOT EXISTS agent_steps (
  agent_id TEXT NOT NULL,
  step_id TEXT NOT NULL,
  message_id TEXT NOT NULL DEFAULT '',
  run_id TEXT NOT NULL DEFAULT '',
  step_index INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'running',
  finish_reason TEXT NOT NULL DEFAULT '',
  input_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (agent_id, step_id)
);
CREATE TABLE IF NOT EXISTS agent_tool_calls (
  agent_id TEXT NOT NULL,
  call_id TEXT NOT NULL,
  step_id TEXT NOT NULL DEFAULT '',
  message_id TEXT NOT NULL DEFAULT '',
  name TEXT NOT NULL DEFAULT '',
  args TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'called',
  content TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (agent_id, call_id)
);
CREATE TABLE IF NOT EXISTS agent_inbox_seen (
  agent_id TEXT NOT NULL,
  msg_id TEXT NOT NULL,
  seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (agent_id, msg_id)
);
CREATE TABLE IF NOT EXISTS outbox (
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL DEFAULT '',
  body TEXT NOT NULL DEFAULT '{}',
  call_id TEXT NOT NULL DEFAULT '',
  dedup_key TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL DEFAULT 0,
  sent_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS outbox_unsent ON outbox(sent_at, created_at);
CREATE TABLE IF NOT EXISTS files (
  id TEXT PRIMARY KEY,
  tenant TEXT NOT NULL DEFAULT 'default',
  name TEXT NOT NULL DEFAULT '',
  media_type TEXT NOT NULL DEFAULT 'application/octet-stream',
  size INTEGER NOT NULL DEFAULT 0,
  sha256 TEXT NOT NULL DEFAULT '',
  rel_path TEXT NOT NULL,
  created_by TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
`

type Agent struct {
	ID            string
	Name          string
	Model         string
	SystemPrompt  string
	Online        bool
	Activity      string
	ContextLimit  int    // model context window in tokens (0 = default 200k)
	Language      string // working language: "zh" | "en" (default "en")
	TurnOwner     string
	TurnEpoch     int64
	TurnExpiresAt *time.Time
}

func (s *Store) CreateAgent(ctx context.Context, id, name, model, prompt string, online bool) (Agent, error) {
	_, err := s.db.ExecContext(ctx, `INSERT INTO agents(id,name,model,system_prompt,online) VALUES(?,?,?,?,?)
		ON CONFLICT (id) DO UPDATE SET name=excluded.name, model=excluded.model, system_prompt=excluded.system_prompt, online=excluded.online, updated_at=CURRENT_TIMESTAMP`,
		id, name, model, prompt, b2i(online))
	if err == nil {
		// Rebuild the projection if the event log is ahead of it (e.g. the agent
		// row was deleted and re-created while events survived).
		_, _ = s.ProjectPending(ctx, id)
	}
	if err != nil {
		return Agent{}, err
	}
	return s.GetAgent(ctx, id)
}

var ErrNotFound = errors.New("not found")

func (s *Store) GetAgent(ctx context.Context, id string) (Agent, error) {
	var a Agent
	var online int
	err := s.db.QueryRowContext(ctx, `SELECT id,name,model,system_prompt,online,activity,context_limit,language FROM agents WHERE id=?`, id).
		Scan(&a.ID, &a.Name, &a.Model, &a.SystemPrompt, &online, &a.Activity, &a.ContextLimit, &a.Language)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	a.Online = online != 0
	return a, err
}

func (s *Store) SetOnline(ctx context.Context, id string, online bool) error {
	res, err := s.db.ExecContext(ctx, `UPDATE agents SET online=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, b2i(online), id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) SetActivity(ctx context.Context, id, activity string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET activity=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, activity, id)
	return err
}

func (s *Store) AllAgents(ctx context.Context) ([]Agent, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,name,model,system_prompt,online,activity,context_limit,language FROM agents ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Agent
	for rows.Next() {
		var a Agent
		var online int
		if err := rows.Scan(&a.ID, &a.Name, &a.Model, &a.SystemPrompt, &online, &a.Activity, &a.ContextLimit, &a.Language); err != nil {
			return nil, err
		}
		a.Online = online != 0
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) DeleteAgent(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM agents WHERE id=?`, id)
	return err
}

// AppendMessageOnce appends a message to the agent's conversation by appending
// a message.appended event (the source of truth) and projecting it. Returns
// created=false when a message with this id already exists (idempotent replay
// of a redelivered inbox message). If m.PrevID is empty the current tip is
// captured at append time.
func (s *Store) AppendMessageOnce(ctx context.Context, m Message) (Message, bool, error) {
	if m.ID == "" {
		m.ID = fmt.Sprintf("m_%d", time.Now().UnixNano())
	}
	if existing, err := s.GetMessage(ctx, m.AgentID, m.ID); err != nil {
		return m, false, err
	} else if existing != nil {
		return *existing, false, nil
	}
	if m.PrevID == "" {
		tip, err := s.AgentTip(ctx, m.AgentID)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return m, false, err
		}
		m.PrevID = tip
	}
	content := m.Content
	if len(content) == 0 {
		content = json.RawMessage(`{}`)
	}
	if _, err := s.AppendEventAndProject(ctx, m.AgentID, EvMessageAppended, map[string]any{
		"id": m.ID, "prev_id": m.PrevID, "role": m.Role, "content": content,
	}); err != nil {
		return m, false, err
	}
	inserted, err := s.GetMessage(ctx, m.AgentID, m.ID)
	if err != nil {
		return m, false, err
	}
	if inserted == nil {
		return m, false, fmt.Errorf("message %s not projected", m.ID)
	}
	return *inserted, true, nil
}

// AppendMessage appends a new message at the agent's chain tip (event-sourced:
// appends a message.appended event and projects it). If m.PrevID is empty the
// current tip is used.
func (s *Store) AppendMessage(ctx context.Context, m Message) (Message, error) {
	msg, _, err := s.AppendMessageOnce(ctx, m)
	return msg, err
}

// SetTipEvent moves the chain tip via a tip.set event (undo/fork).
func (s *Store) SetTipEvent(ctx context.Context, agentID, tipID string) error {
	_, err := s.AppendEventAndProject(ctx, agentID, EvTipSet, map[string]any{"tip_id": tipID})
	return err
}

// AppendSynthetic appends a system-injected message via a synthetic event
// (restart notices, resume-budget exhaustion, etc.). Idempotent by ID.
func (s *Store) AppendSynthetic(ctx context.Context, m Message) (Message, bool, error) {
	if m.ID == "" {
		m.ID = fmt.Sprintf("syn_%d", time.Now().UnixNano())
	}
	if existing, err := s.GetMessage(ctx, m.AgentID, m.ID); err != nil {
		return m, false, err
	} else if existing != nil {
		return *existing, false, nil
	}
	if m.PrevID == "" {
		tip, err := s.AgentTip(ctx, m.AgentID)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return m, false, err
		}
		m.PrevID = tip
	}
	content := m.Content
	if len(content) == 0 {
		content = json.RawMessage(`{}`)
	}
	var text string
	var cm map[string]any
	if json.Unmarshal(content, &cm) == nil {
		text, _ = cm["text"].(string)
	}
	if _, err := s.AppendEventAndProject(ctx, m.AgentID, EvSynthetic, map[string]any{
		"id": m.ID, "prev_id": m.PrevID, "text": text, "content": content,
	}); err != nil {
		return m, false, err
	}
	// A synthetic message that carries a report body (budget-exhausted
	// terminal notice) also refreshes the last-report clock.
	if cm != nil && cm["content"] != nil {
		_ = s.SetLastReportAt(ctx, m.AgentID)
	}
	inserted, err := s.GetMessage(ctx, m.AgentID, m.ID)
	if err != nil {
		return m, false, err
	}
	if inserted == nil {
		return m, false, fmt.Errorf("synthetic %s not projected", m.ID)
	}
	return *inserted, true, nil
}

// CompactionDoc is the checkpoint payload recorded by a compacted event.
type CompactionDoc struct {
	Summary      string `json:"summary"`
	Reason       string `json:"reason,omitempty"`
	TailFrom     string `json:"tail_from"`
	FoldedCount  int    `json:"folded_count"`
	FoldedTokens int    `json:"folded_tokens"`
}

// AppendCompacted appends a compaction checkpoint via a compacted event
// (the checkpoint message row + summary are a projection).
func (s *Store) AppendCompacted(ctx context.Context, agentID string, doc CompactionDoc) (string, error) {
	id := fmt.Sprintf("cmp_%d", time.Now().UnixNano())
	tip, _ := s.AgentTip(ctx, agentID)
	body, _ := json.Marshal(doc)
	if _, err := s.AppendEventAndProject(ctx, agentID, EvCompacted, map[string]any{
		"id": id, "prev_id": tip, "reason": doc.Reason, "tail_from": doc.TailFrom,
		"folded_count": doc.FoldedCount, "folded_tokens": doc.FoldedTokens, "body": json.RawMessage(body),
	}); err != nil {
		return "", err
	}
	return id, nil
}

// Messages returns the agent's current visible chain (oldest-first, up to
// limit). Undone/forked-away rows are not reachable from the tip and are
// therefore not returned.
func (s *Store) Messages(ctx context.Context, agentID string, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 100
	}
	tip, err := s.AgentTip(ctx, agentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return []Message{}, nil
		}
		return nil, err
	}
	return s.Chain(ctx, agentID, tip, limit, "")
}

// SetPlan replaces the agent's todo list via a todo.set event (the plans table
// is a projection). If the agent row does not exist (legacy/test callers that
// write a plan for an unknown agent) it falls back to a direct write.
func (s *Store) SetPlan(ctx context.Context, agentID string, plan json.RawMessage) error {
	if _, err := s.GetAgent(ctx, agentID); err != nil {
		_, werr := s.db.ExecContext(ctx, `INSERT INTO plans(agent_id,plan) VALUES(?,?)
			ON CONFLICT (agent_id) DO UPDATE SET plan=excluded.plan, updated_at=CURRENT_TIMESTAMP`, agentID, string(plan))
		return werr
	}
	_, err := s.AppendEventAndProject(ctx, agentID, EvTodoSet, map[string]any{"plan": string(plan)})
	return err
}

func (s *Store) GetPlan(ctx context.Context, agentID string) (json.RawMessage, error) {
	var p string
	err := s.db.QueryRowContext(ctx, `SELECT plan FROM plans WHERE agent_id=?`, agentID).Scan(&p)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return json.RawMessage(p), err
}

func (s *Store) AddReport(ctx context.Context, agentID string, body json.RawMessage) (string, error) {
	id := fmt.Sprintf("r_%d", time.Now().UnixNano())
	if len(body) == 0 {
		body = json.RawMessage(`{}`)
	}
	_, err := s.AppendEventAndProject(ctx, agentID, EvReportAdded, map[string]any{"id": id, "body": body})
	return id, err
}

func (s *Store) Reports(ctx context.Context, agentID string) ([]json.RawMessage, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM reports WHERE agent_id=? ORDER BY created_at`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []json.RawMessage
	for rows.Next() {
		var b string
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		out = append(out, json.RawMessage(b))
	}
	return out, rows.Err()
}

type Invocation struct {
	CallID       string          `json:"call_id"`
	AgentID      string          `json:"agent_id"`
	ServiceID    string          `json:"service_id"`
	ResourceType string          `json:"resource_type"`
	ResourceID   string          `json:"resource_id"`
	Method       string          `json:"method"`
	Args         json.RawMessage `json:"args"`
	Status       string          `json:"status"`
	Result       json.RawMessage `json:"result,omitempty"`
	Error        json.RawMessage `json:"error,omitempty"`
}

func (s *Store) CreateInvocation(ctx context.Context, inv Invocation) error {
	if len(inv.Args) == 0 {
		inv.Args = json.RawMessage(`{}`)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO invocations(call_id,agent_id,service_id,resource_type,resource_id,method,args,status)
		VALUES(?,?,?,?,?,?,?,?)`, inv.CallID, inv.AgentID, inv.ServiceID, inv.ResourceType, inv.ResourceID, inv.Method, string(inv.Args), inv.Status)
	return err
}

func (s *Store) GetInvocation(ctx context.Context, callID string) (Invocation, error) {
	var inv Invocation
	var args string
	var result, errj sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT call_id,agent_id,service_id,resource_type,resource_id,method,args,status,result,error FROM invocations WHERE call_id=?`, callID).
		Scan(&inv.CallID, &inv.AgentID, &inv.ServiceID, &inv.ResourceType, &inv.ResourceID, &inv.Method, &args, &inv.Status, &result, &errj)
	if errors.Is(err, sql.ErrNoRows) {
		return inv, ErrNotFound
	}
	if err != nil {
		return inv, err
	}
	inv.Args = json.RawMessage(args)
	if result.Valid {
		inv.Result = json.RawMessage(result.String)
	}
	if errj.Valid {
		inv.Error = json.RawMessage(errj.String)
	}
	return inv, nil
}

func (s *Store) MarkInvocationStatus(ctx context.Context, callID, from, to string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE invocations SET status=?, updated_at=CURRENT_TIMESTAMP WHERE call_id=? AND status=?`, to, callID, from)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) FinishInvocation(ctx context.Context, callID, status string, result, errJSON json.RawMessage) (bool, error) {
	var r, e any
	if result != nil {
		r = string(result)
	}
	if errJSON != nil {
		e = string(errJSON)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE invocations SET status=?, result=?, error=?, updated_at=CURRENT_TIMESTAMP WHERE call_id=? AND status IN ('pending','accepted')`,
		status, r, e, callID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) InvocationsForAgent(ctx context.Context, agentID string) ([]Invocation, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT call_id,agent_id,service_id,resource_type,resource_id,method,args,status,result,error FROM invocations WHERE agent_id=? ORDER BY created_at`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Invocation
	for rows.Next() {
		var inv Invocation
		var args string
		var result, errj sql.NullString
		if err := rows.Scan(&inv.CallID, &inv.AgentID, &inv.ServiceID, &inv.ResourceType, &inv.ResourceID, &inv.Method, &args, &inv.Status, &result, &errj); err != nil {
			return nil, err
		}
		inv.Args = json.RawMessage(args)
		if result.Valid {
			inv.Result = json.RawMessage(result.String)
		}
		if errj.Valid {
			inv.Error = json.RawMessage(errj.String)
		}
		out = append(out, inv)
	}
	return out, rows.Err()
}

func (s *Store) UpsertService(ctx context.Context, serviceID string, manifest json.RawMessage) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO resource_services(service_id,manifest) VALUES(?,?)
		ON CONFLICT (service_id) DO UPDATE SET manifest=excluded.manifest, updated_at=CURRENT_TIMESTAMP`, serviceID, string(manifest))
	return err
}

func (s *Store) Services(ctx context.Context) (map[string]json.RawMessage, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT service_id,manifest FROM resource_services`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]json.RawMessage{}
	for rows.Next() {
		var id, m string
		if err := rows.Scan(&id, &m); err != nil {
			return nil, err
		}
		out[id] = json.RawMessage(m)
	}
	return out, rows.Err()
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Message is one entry of an agent's message chain.
type Message struct {
	ID      string          `json:"id"`
	AgentID string          `json:"agent_id"`
	Seq     int64           `json:"seq"`
	PrevID  string          `json:"prev_id"`
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// FileMeta is one row of the public file service metadata.
type FileMeta struct {
	Code      string `json:"code"`
	Tenant    string `json:"tenant,omitempty"`
	Name      string `json:"name"`
	MediaType string `json:"media_type"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
	RelPath   string `json:"rel_path,omitempty"`
	CreatedBy string `json:"created_by,omitempty"`
}

func (s *Store) PutFile(ctx context.Context, m FileMeta) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO files(id,tenant,name,media_type,size,sha256,rel_path,created_by) VALUES(?,?,?,?,?,?,?,?)
		ON CONFLICT (id) DO UPDATE SET name=excluded.name, media_type=excluded.media_type, size=excluded.size, sha256=excluded.sha256, rel_path=excluded.rel_path`,
		m.Code, m.Tenant, m.Name, m.MediaType, m.Size, m.SHA256, m.RelPath, m.CreatedBy)
	return err
}

func (s *Store) GetFile(ctx context.Context, code string) (FileMeta, error) {
	var m FileMeta
	var tenant, created sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT id,tenant,name,media_type,size,sha256,rel_path,created_by FROM files WHERE id=?`, code).
		Scan(&m.Code, &tenant, &m.Name, &m.MediaType, &m.Size, &m.SHA256, &m.RelPath, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	m.Tenant, m.CreatedBy = tenant.String, created.String
	return m, err
}

func (s *Store) DeleteFile(ctx context.Context, code string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM files WHERE id=?`, code)
	return err
}

func (s *Store) ListFiles(ctx context.Context) ([]FileMeta, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,tenant,name,media_type,size,sha256,rel_path,created_by FROM files ORDER BY created_at DESC LIMIT 500`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FileMeta
	for rows.Next() {
		var m FileMeta
		var tenant, created sql.NullString
		if err := rows.Scan(&m.Code, &tenant, &m.Name, &m.MediaType, &m.Size, &m.SHA256, &m.RelPath, &created); err != nil {
			return nil, err
		}
		m.Tenant, m.CreatedBy = tenant.String, created.String
		out = append(out, m)
	}
	return out, rows.Err()
}

// ResourceRequest is an agent's ask for a resource, decided by an admin.
type ResourceRequest struct {
	ID           string `json:"id"`
	AgentID      string `json:"agent_id"`
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id"`
	Reason       string `json:"reason"`
	Scope        string `json:"scope"`
	Role         string `json:"role"`
	TTLSeconds   int    `json:"ttl_seconds"`
	Status       string `json:"status"` // pending|approved|denied|provisioning|active|failed|cancelled|expired
	DecidedBy    string `json:"decided_by,omitempty"`
	DecidedAt    string `json:"decided_at,omitempty"`
	Result       string `json:"result,omitempty"`
	Error        string `json:"error,omitempty"`
	CreatedAt    string `json:"created_at,omitempty"`
}

func (s *Store) CreateResourceRequest(ctx context.Context, r ResourceRequest) (ResourceRequest, bool, error) {
	if r.AgentID == "" || r.ResourceType == "" {
		return r, false, errors.New("agent_id and resource_type are required")
	}
	// dedupe: one pending request per (agent, type, resource_id)
	var existingID string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM resource_requests WHERE agent_id=? AND resource_type=? AND resource_id=? AND status='pending' LIMIT 1`,
		r.AgentID, r.ResourceType, r.ResourceID).Scan(&existingID)
	if err == nil {
		ex, gerr := s.GetResourceRequest(ctx, existingID)
		return ex, false, gerr
	}
	r.ID = fmt.Sprintf("req_%d", time.Now().UnixNano())
	r.Status = "pending"
	_, err = s.db.ExecContext(ctx, `INSERT INTO resource_requests(id,agent_id,resource_type,resource_id,reason,scope,role,ttl_seconds,status) VALUES(?,?,?,?,?,?,?,?,?)`,
		r.ID, r.AgentID, r.ResourceType, r.ResourceID, r.Reason, r.Scope, r.Role, r.TTLSeconds, r.Status)
	if err != nil {
		return r, false, err
	}
	got, gerr := s.GetResourceRequest(ctx, r.ID)
	return got, true, gerr
}

func scanRequest(sc interface{ Scan(...any) error }) (ResourceRequest, error) {
	var r ResourceRequest
	var decidedAt, result, errStr sql.NullString
	var createdAt string
	err := sc.Scan(&r.ID, &r.AgentID, &r.ResourceType, &r.ResourceID, &r.Reason, &r.Scope, &r.Role, &r.TTLSeconds, &r.Status, &r.DecidedBy, &decidedAt, &result, &errStr, &createdAt)
	r.DecidedAt, r.Result, r.Error, r.CreatedAt = decidedAt.String, result.String, errStr.String, createdAt
	return r, err
}

func (s *Store) GetResourceRequest(ctx context.Context, id string) (ResourceRequest, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id,agent_id,resource_type,resource_id,reason,scope,role,ttl_seconds,status,decided_by,decided_at,result,error,created_at FROM resource_requests WHERE id=?`, id)
	r, err := scanRequest(row)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}

func (s *Store) ListResourceRequests(ctx context.Context, status string) ([]ResourceRequest, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,agent_id,resource_type,resource_id,reason,scope,role,ttl_seconds,status,decided_by,decided_at,result,error,created_at FROM resource_requests WHERE (?='' OR status=?) ORDER BY created_at DESC LIMIT 200`, status, status)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ResourceRequest
	for rows.Next() {
		r, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) SetResourceRequestStatus(ctx context.Context, id, status, decidedBy, result, errStr string) error {
	var dec any
	if decidedBy != "" {
		dec = decidedBy
	}
	var res any
	if result != "" {
		res = result
	}
	var er any
	if errStr != "" {
		er = errStr
	}
	_, err := s.db.ExecContext(ctx, `UPDATE resource_requests SET status=?, decided_by=COALESCE(?,decided_by), decided_at=CURRENT_TIMESTAMP, result=COALESCE(?,result), error=? , updated_at=CURRENT_TIMESTAMP WHERE id=?`,
		status, dec, res, er, id)
	return err
}

// SetResourceRequestRoleScope records the effective role/scope chosen by the
// approver on the request row (so provision_result caches the right role).
func (s *Store) SetResourceRequestRoleScope(ctx context.Context, id, role, scope string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE resource_requests SET role=?, scope=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, role, scope, id)
	return err
}

// SetLanguage sets the agent's working language ("zh" | "en").
func (s *Store) SetLanguage(ctx context.Context, agentID, lang string) error {
	if lang != "zh" && lang != "en" {
		return fmt.Errorf("language must be zh or en")
	}
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET language=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, lang, agentID)
	return err
}

// SetContextLimit sets the agent's model context window (tokens).
func (s *Store) SetContextLimit(ctx context.Context, agentID string, limit int) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET context_limit=?, updated_at=CURRENT_TIMESTAMP WHERE id=?`, limit, agentID)
	return err
}

// CreateFork creates a new agent that starts at forkTip (sharing the parent's
// message chain prefix; O(1), messages are never copied).
func (s *Store) CreateFork(ctx context.Context, id, name, model, prompt string, online bool, contextLimit int, forkTip string) (Agent, error) {
	a, err := s.CreateAgent(ctx, id, name, model, prompt, online)
	if err != nil {
		return a, err
	}
	if contextLimit > 0 {
		_ = s.SetContextLimit(ctx, id, contextLimit)
	}
	if err := s.SetTipEvent(ctx, id, forkTip); err != nil {
		return a, err
	}
	if parent, perr := s.GetAgent(ctx, id); perr == nil {
		_ = parent
	}
	return s.GetAgent(ctx, id)
}
