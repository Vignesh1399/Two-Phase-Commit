package core

import (
	"log"
)

// TryAcquireLock attempts to acquire a lock on a client record (non-blocking)
// Returns true if lock was acquired, false if already locked
func (s *PaxosServer) TryAcquireLock(clientId string) bool {
	s.LockMu.Lock()
	defer s.LockMu.Unlock()

	// Check if already locked
	if s.LockTable[clientId] {
		log.Printf("[Node: %s] Lock acquisition FAILED for client %s (already locked)", s.NodeId, clientId)
		return false
	}

	// Acquire lock
	s.LockTable[clientId] = true
	log.Printf("[Node: %s] Lock ACQUIRED for client %s", s.NodeId, clientId)
	return true
}

// TryAcquireLocks attempts to acquire locks on multiple clients atomically
// Returns true if all locks were acquired, false otherwise
// If any lock fails, all acquired locks are released (all-or-nothing)
func (s *PaxosServer) TryAcquireLocks(clientIds ...string) bool {
	s.LockMu.Lock()
	defer s.LockMu.Unlock()

	// First check if all locks are available
	for _, clientId := range clientIds {
		if s.LockTable[clientId] {
			log.Printf("[Node: %s] Lock acquisition FAILED for clients %v (client %s already locked)",
				s.NodeId, clientIds, clientId)
			return false
		}
	}

	// All locks available, acquire them all
	for _, clientId := range clientIds {
		s.LockTable[clientId] = true
	}

	log.Printf("[Node: %s] Locks ACQUIRED for clients %v", s.NodeId, clientIds)
	return true
}

// ReleaseLock releases a lock on a client record
func (s *PaxosServer) ReleaseLock(clientId string) {
	s.LockMu.Lock()
	defer s.LockMu.Unlock()

	if !s.LockTable[clientId] {
		log.Printf("[Node: %s] WARNING: Attempted to release unlocked client %s", s.NodeId, clientId)
		return
	}

	delete(s.LockTable, clientId)
	log.Printf("[Node: %s] Lock RELEASED for client %s", s.NodeId, clientId)
}

// ReleaseLocks releases locks on multiple clients
func (s *PaxosServer) ReleaseLocks(clientIds ...string) {
	s.LockMu.Lock()
	defer s.LockMu.Unlock()

	for _, clientId := range clientIds {
		if s.LockTable[clientId] {
			delete(s.LockTable, clientId)
			log.Printf("[Node: %s] Lock RELEASED for client %s", s.NodeId, clientId)
		} else {
			log.Printf("[Node: %s] WARNING: Attempted to release unlocked client %s", s.NodeId, clientId)
		}
	}
}

// ReleaseAllLocks releases all locks held by this node (used when node is killed)
func (s *PaxosServer) ReleaseAllLocks() {
	s.LockMu.Lock()
	defer s.LockMu.Unlock()

	if len(s.LockTable) == 0 {
		return
	}

	log.Printf("[Node: %s] Releasing ALL locks (%d locks held)", s.NodeId, len(s.LockTable))
	for clientId := range s.LockTable {
		delete(s.LockTable, clientId)
		log.Printf("[Node: %s] Lock RELEASED for client %s (node killed)", s.NodeId, clientId)
	}
}

// IsLocked checks if a client record is currently locked
func (s *PaxosServer) IsLocked(clientId string) bool {
	s.LockMu.RLock()
	defer s.LockMu.RUnlock()

	return s.LockTable[clientId]
}

// GetLockedClients returns a list of all currently locked clients (for debugging)
func (s *PaxosServer) GetLockedClients() []string {
	s.LockMu.RLock()
	defer s.LockMu.RUnlock()

	locked := make([]string, 0, len(s.LockTable))
	for clientId, isLocked := range s.LockTable {
		if isLocked {
			locked = append(locked, clientId)
		}
	}
	return locked
}
