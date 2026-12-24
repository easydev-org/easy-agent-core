//go:build windows

package arp

// WatchParentDeath is a no-op on Windows: the launcher places every child in a
// Job Object created with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, so when the
// launcher process exits (gracefully or not) the OS terminates the whole job
// tree — no cooperation from the child is needed.
func WatchParentDeath() {}
