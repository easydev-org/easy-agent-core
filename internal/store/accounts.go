package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// AccountBinding is the strict 1:1 binding of (agent_id, service_id) to a
// provider-side account id. AccountID is NULL when the agent has no account on
// that service (no resources may be invoked there).
type AccountBinding struct {
	AgentID   string `json:"agent_id"`
	ServiceID string `json:"service_id"`
	AccountID string `json:"account_id,omitempty"`
}

// AccountResource is a cached read model of one resource held by an account
// (the provider's account store is the source of truth).
type AccountResource struct {
	AccountID    string     `json:"account_id"`
	ServiceID    string     `json:"service_id"`
	ResourceType string     `json:"resource_type"`
	ResourceID   string     `json:"resource_id"`
	Role         string     `json:"role,omitempty"`
	Scope        string     `json:"scope,omitempty"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
}

// BindAccount sets (or replaces) the account bound to (agentID, serviceID).
// An empty accountID clears the binding (stored as NULL).
func (s *Store) BindAccount(ctx context.Context, agentID, serviceID, accountID string) error {
	if agentID == "" || serviceID == "" {
		return errors.New("agent_id and service_id are required")
	}
	var aid any
	if accountID != "" {
		aid = accountID
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO agent_accounts(agent_id,service_id,account_id) VALUES(?,?,?)
		ON CONFLICT (agent_id,service_id) DO UPDATE SET account_id=excluded.account_id, updated_at=CURRENT_TIMESTAMP`,
		agentID, serviceID, aid)
	return err
}

// UnbindAccount removes the (agent, service) binding entirely.
func (s *Store) UnbindAccount(ctx context.Context, agentID, serviceID string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM agent_accounts WHERE agent_id=? AND service_id=?`, agentID, serviceID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// GetAccountBinding returns the binding for (agent, service). found=false
// means no row exists (equivalent to no account); AccountID empty means
// explicitly bound to NULL.
func (s *Store) GetAccountBinding(ctx context.Context, agentID, serviceID string) (AccountBinding, bool, error) {
	b := AccountBinding{AgentID: agentID, ServiceID: serviceID}
	var aid sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT account_id FROM agent_accounts WHERE agent_id=? AND service_id=?`, agentID, serviceID).Scan(&aid)
	if errors.Is(err, sql.ErrNoRows) {
		return b, false, nil
	}
	if err != nil {
		return b, false, err
	}
	b.AccountID = aid.String
	return b, true, nil
}

// AccountForAgent returns the account id bound to (agent, service), or "" when
// unbound / bound to NULL.
func (s *Store) AccountForAgent(ctx context.Context, agentID, serviceID string) (string, error) {
	b, _, err := s.GetAccountBinding(ctx, agentID, serviceID)
	return b.AccountID, err
}

// ListAccountBindings lists bindings, optionally filtered by agent.
func (s *Store) ListAccountBindings(ctx context.Context, agentID string) ([]AccountBinding, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT agent_id,service_id,account_id FROM agent_accounts WHERE (?='' OR agent_id=?) ORDER BY agent_id,service_id`, agentID, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AccountBinding
	for rows.Next() {
		var b AccountBinding
		var aid sql.NullString
		if err := rows.Scan(&b.AgentID, &b.ServiceID, &aid); err != nil {
			return nil, err
		}
		b.AccountID = aid.String
		out = append(out, b)
	}
	return out, rows.Err()
}

// AgentsForAccount returns every agent bound to this account (two agents can
// share an account if an admin binds them so; normally 1:1).
func (s *Store) AgentsForAccount(ctx context.Context, serviceID, accountID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT agent_id FROM agent_accounts WHERE service_id=? AND account_id=? ORDER BY agent_id`, serviceID, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// UpsertAccount records an account (read cache / ownership) for a service.
func (s *Store) UpsertAccount(ctx context.Context, serviceID, accountID string) error {
	if serviceID == "" || accountID == "" {
		return errors.New("service_id and account_id are required")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO accounts(account_id,service_id) VALUES(?,?)
		ON CONFLICT (account_id) DO UPDATE SET service_id=excluded.service_id, updated_at=CURRENT_TIMESTAMP`, accountID, serviceID)
	return err
}

// GetAccountService returns the service recorded for an account ("" if unknown).
func (s *Store) GetAccountService(ctx context.Context, accountID string) (string, error) {
	var svc string
	err := s.db.QueryRowContext(ctx, `SELECT service_id FROM accounts WHERE account_id=?`, accountID).Scan(&svc)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return svc, err
}

// AccountsForService lists known accounts of a service.
func (s *Store) AccountsForService(ctx context.Context, serviceID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT account_id FROM accounts WHERE (?='' OR service_id=?) ORDER BY created_at`, serviceID, serviceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// PutAccountResource records one resource on an account (read cache of the
// provider's authoritative list; role/scope normally also live in the
// resource service).
func (s *Store) PutAccountResource(ctx context.Context, serviceID, accountID string, r AccountResource) error {
	if accountID == "" || r.ResourceType == "" || r.ResourceID == "" {
		return errors.New("account_id, resource_type and resource_id are required")
	}
	var exp any
	if r.ExpiresAt != nil {
		exp = r.ExpiresAt.UTC().Format(time.RFC3339)
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO account_resources(account_id,resource_type,resource_id,role,scope,expires_at) VALUES(?,?,?,?,?,?)
		ON CONFLICT (account_id,resource_type,resource_id) DO UPDATE SET role=excluded.role, scope=excluded.scope, expires_at=excluded.expires_at, updated_at=CURRENT_TIMESTAMP`,
		accountID, r.ResourceType, r.ResourceID, r.Role, r.Scope, exp)
	if err != nil {
		return err
	}
	if serviceID != "" {
		return s.UpsertAccount(ctx, serviceID, accountID)
	}
	return nil
}

// RemoveAccountResource deletes one resource from an account.
func (s *Store) RemoveAccountResource(ctx context.Context, accountID, resourceType, resourceID string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM account_resources WHERE account_id=? AND resource_type=? AND resource_id=?`, accountID, resourceType, resourceID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ListAccountResources lists cached resources, optionally filtered by account.
func (s *Store) ListAccountResources(ctx context.Context, accountID string) ([]AccountResource, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT account_id,resource_type,resource_id,role,scope,expires_at FROM account_resources WHERE (?='' OR account_id=?) ORDER BY account_id,resource_type,resource_id`, accountID, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AccountResource
	for rows.Next() {
		var r AccountResource
		var exp sql.NullString
		if err := rows.Scan(&r.AccountID, &r.ResourceType, &r.ResourceID, &r.Role, &r.Scope, &exp); err != nil {
			return nil, err
		}
		if exp.Valid && exp.String != "" {
			if t, perr := time.Parse(time.RFC3339, exp.String); perr == nil {
				r.ExpiresAt = &t
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// FindAccountResource looks up one cached resource on an account.
func (s *Store) FindAccountResource(ctx context.Context, accountID, resourceType, resourceID string) (AccountResource, bool, error) {
	var r AccountResource
	var exp sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT account_id,resource_type,resource_id,role,scope,expires_at FROM account_resources WHERE account_id=? AND resource_type=? AND resource_id=?`,
		accountID, resourceType, resourceID).Scan(&r.AccountID, &r.ResourceType, &r.ResourceID, &r.Role, &r.Scope, &exp)
	if errors.Is(err, sql.ErrNoRows) {
		return r, false, nil
	}
	if err != nil {
		return r, false, err
	}
	if exp.Valid && exp.String != "" {
		if t, perr := time.Parse(time.RFC3339, exp.String); perr == nil {
			r.ExpiresAt = &t
		}
	}
	return r, true, nil
}

// AccountsHoldingResource returns the account ids (and their service ids) that
// hold this resource in the read cache.
func (s *Store) AccountsHoldingResource(ctx context.Context, resourceType, resourceID string) ([]AccountResource, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.account_id,COALESCE(a.service_id,''),r.resource_type,r.resource_id,r.role,r.scope,r.expires_at
		FROM account_resources r LEFT JOIN accounts a ON a.account_id=r.account_id
		WHERE r.resource_type=? AND r.resource_id=? ORDER BY r.account_id`, resourceType, resourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AccountResource
	for rows.Next() {
		var r AccountResource
		var exp sql.NullString
		if err := rows.Scan(&r.AccountID, &r.ServiceID, &r.ResourceType, &r.ResourceID, &r.Role, &r.Scope, &exp); err != nil {
			return nil, err
		}
		if exp.Valid && exp.String != "" {
			if t, perr := time.Parse(time.RFC3339, exp.String); perr == nil {
				r.ExpiresAt = &t
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// MigrateGrantsToAccounts converts legacy resource_grants rows into per-
// (agent, service) accounts holding the granted resources. It is idempotent:
// grants that already have a corresponding account resource are skipped, and
// existing account bindings are never overwritten.
//
// serviceOf maps resource_type → service_id (from cached manifests); grants for
// types without a known service are skipped.
func (s *Store) MigrateGrantsToAccounts(ctx context.Context, serviceOf map[string]string) (int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT agent_id,resource_type,resource_id,role,scope,expires_at FROM resource_grants WHERE active=1 ORDER BY id`)
	if err != nil {
		return 0, err
	}
	type grantRow struct {
		agent, rt, rid, role, scope string
		exp                         sql.NullString
	}
	var grants []grantRow
	for rows.Next() {
		var g grantRow
		if err := rows.Scan(&g.agent, &g.rt, &g.rid, &g.role, &g.scope, &g.exp); err != nil {
			rows.Close()
			return 0, err
		}
		grants = append(grants, g)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	migrated := 0
	for _, g := range grants {
		svcID := serviceOf[g.rt]
		if svcID == "" {
			continue
		}
		binding, found, err := s.GetAccountBinding(ctx, g.agent, svcID)
		if err != nil {
			return migrated, err
		}
		aid := binding.AccountID
		if !found || aid == "" {
			aid = fmt.Sprintf("acc_%d", time.Now().UnixNano())
			// ensure unique even within the same nanosecond loop
			for i := 0; ; i++ {
				svc, err := s.GetAccountService(ctx, aid)
				if err != nil {
					return migrated, err
				}
				if svc == "" {
					break
				}
				aid = fmt.Sprintf("acc_%d_%d", time.Now().UnixNano(), i+1)
			}
			if err := s.BindAccount(ctx, g.agent, svcID, aid); err != nil {
				return migrated, err
			}
			if err := s.UpsertAccount(ctx, svcID, aid); err != nil {
				return migrated, err
			}
		}
		r := AccountResource{AccountID: aid, ServiceID: svcID, ResourceType: g.rt, ResourceID: g.rid, Role: g.role, Scope: g.scope}
		if g.exp.Valid && g.exp.String != "" {
			if t, perr := time.Parse(time.RFC3339, g.exp.String); perr == nil {
				r.ExpiresAt = &t
			}
		}
		if err := s.PutAccountResource(ctx, svcID, aid, r); err != nil {
			return migrated, err
		}
		migrated++
	}
	return migrated, nil
}
