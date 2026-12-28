package arp

import (
	"sort"
	"sync"
	"time"
)

// ResourceBinding is one resource held by an account, with the role/scope the
// account was granted for that resource. Providers are the source of truth for
// accounts and their resource lists; core stores only (agent, service) → account.
type ResourceBinding struct {
	ResourceType string     `json:"resource_type"`
	ResourceID   string     `json:"resource_id"`
	Role         string     `json:"role,omitempty"`
	Scope        string     `json:"scope,omitempty"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
}

// Expired reports whether the binding's TTL has elapsed.
func (b ResourceBinding) Expired() bool {
	return b.ExpiresAt != nil && b.ExpiresAt.Before(time.Now())
}

// Account is a provider-side holder of multiple resources. Core binds each
// (agent_id, service_id) to exactly one account id (or none). Sharing a
// resource between agents means two accounts both hold that resource; the
// provider never sees agent identities.
type Account struct {
	ID        string            `json:"account_id"`
	Resources []ResourceBinding `json:"resources"`
}

// AccountStore is the provider-side account registry: accounts and the
// resources each account holds. Handlers see only the account id (injected by
// core into the invoke payload); resource-level permission is judged here from
// the account's resource list.
type AccountStore interface {
	// PutAccount creates an account (idempotent) or returns the existing one.
	PutAccount(accountID string) Account
	// GetAccount returns the account and its resource list.
	GetAccount(accountID string) (Account, bool)
	// PutResource adds or updates one resource binding on an account (creating
	// the account if it does not exist yet).
	PutResource(accountID string, b ResourceBinding) error
	// RemoveResource removes one resource binding from an account.
	RemoveResource(accountID, resourceType, resourceID string) bool
	// FindResource looks up one resource binding in an account.
	FindResource(accountID, resourceType, resourceID string) (ResourceBinding, bool)
	// AccountsForResource returns the ids of accounts holding this resource
	// (used for event fan-out).
	AccountsForResource(resourceType, resourceID string) []string
}

// MemoryAccountStore is the default in-memory AccountStore. Production
// services may plug their own persistent store via Options.AccountStore.
type MemoryAccountStore struct {
	mu       sync.RWMutex
	accounts map[string]map[string]ResourceBinding // accountID -> (rt\x00rid) -> binding
}

// NewMemoryAccountStore creates an empty in-memory account store.
func NewMemoryAccountStore() *MemoryAccountStore {
	return &MemoryAccountStore{accounts: map[string]map[string]ResourceBinding{}}
}

func accountResKey(rt, rid string) string { return rt + "\x00" + rid }

func (m *MemoryAccountStore) snapshot(id string, resources map[string]ResourceBinding) Account {
	out := Account{ID: id, Resources: make([]ResourceBinding, 0, len(resources))}
	for _, b := range resources {
		out.Resources = append(out.Resources, b)
	}
	sort.Slice(out.Resources, func(i, j int) bool {
		if out.Resources[i].ResourceType != out.Resources[j].ResourceType {
			return out.Resources[i].ResourceType < out.Resources[j].ResourceType
		}
		return out.Resources[i].ResourceID < out.Resources[j].ResourceID
	})
	return out
}

func (m *MemoryAccountStore) PutAccount(accountID string) Account {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.accounts[accountID] == nil {
		m.accounts[accountID] = map[string]ResourceBinding{}
	}
	return m.snapshot(accountID, m.accounts[accountID])
}

func (m *MemoryAccountStore) GetAccount(accountID string) (Account, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res, ok := m.accounts[accountID]
	if !ok {
		return Account{}, false
	}
	return m.snapshot(accountID, res), true
}

func (m *MemoryAccountStore) PutResource(accountID string, b ResourceBinding) error {
	if b.ResourceType == "" || b.ResourceID == "" {
		return NewError(ErrInvalidArgs, "resource_type and resource_id are required", nil)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.accounts[accountID] == nil {
		m.accounts[accountID] = map[string]ResourceBinding{}
	}
	m.accounts[accountID][accountResKey(b.ResourceType, b.ResourceID)] = b
	return nil
}

func (m *MemoryAccountStore) RemoveResource(accountID, resourceType, resourceID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	res, ok := m.accounts[accountID]
	if !ok {
		return false
	}
	key := accountResKey(resourceType, resourceID)
	if _, ok := res[key]; !ok {
		return false
	}
	delete(res, key)
	return true
}

func (m *MemoryAccountStore) FindResource(accountID, resourceType, resourceID string) (ResourceBinding, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res, ok := m.accounts[accountID]
	if !ok {
		return ResourceBinding{}, false
	}
	b, ok := res[accountResKey(resourceType, resourceID)]
	return b, ok
}

func (m *MemoryAccountStore) AccountsForResource(resourceType, resourceID string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	key := accountResKey(resourceType, resourceID)
	var out []string
	for aid, res := range m.accounts {
		if _, ok := res[key]; ok {
			out = append(out, aid)
		}
	}
	sort.Strings(out)
	return out
}
