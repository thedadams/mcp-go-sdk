// Copyright 2025 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.

package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

// StoredSession is the durable state needed to reconstruct a stateful
// Streamable HTTP session.
type StoredSession struct {
	// State is the MCP protocol state.
	State ServerSessionState `json:"state"`

	// UserID is the authenticated user that created the session. It preserves
	// StreamableHTTPHandler's session-hijacking protection across restoration.
	UserID string `json:"userID,omitempty"`
}

// SessionStore persists stateful Streamable HTTP sessions.
//
// Implementations must be safe for concurrent use. Load and Store must not
// retain or return mutable state shared with their caller. Durable stores must
// expire abandoned sessions according to their own retention policy.
type SessionStore interface {
	// Load retrieves sessionID.
	//
	// If the session does not exist or has expired, the returned error must
	// wrap [ErrSessionMissing].
	Load(ctx context.Context, sessionID string) (*StoredSession, error)

	// Store creates or replaces sessionID.
	//
	// Store must complete durably before returning nil.
	Store(ctx context.Context, sessionID string, session *StoredSession) error

	// Delete permanently removes sessionID.
	//
	// Delete should be idempotent.
	Delete(ctx context.Context, sessionID string) error
}

// MemorySessionStore is an in-memory [SessionStore]. Its zero value is ready
// for use. It is intended for tests and simple examples, and does not expire
// abandoned sessions.
type MemorySessionStore struct {
	mu       sync.Mutex
	sessions map[string]*StoredSession
}

// Load implements [SessionStore.Load].
func (s *MemorySessionStore) Load(_ context.Context, sessionID string) (*StoredSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil, fmt.Errorf("%q: %w", sessionID, ErrSessionMissing)
	}
	return cloneStoredSession(session)
}

// Store implements [SessionStore.Store].
func (s *MemorySessionStore) Store(_ context.Context, sessionID string, session *StoredSession) error {
	clone, err := cloneStoredSession(session)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions == nil {
		s.sessions = make(map[string]*StoredSession)
	}
	s.sessions[sessionID] = clone
	return nil
}

// Delete implements [SessionStore.Delete].
func (s *MemorySessionStore) Delete(_ context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, sessionID)
	return nil
}

func cloneStoredSession(session *StoredSession) (*StoredSession, error) {
	if session == nil {
		return nil, fmt.Errorf("nil stored session")
	}
	data, err := json.Marshal(session)
	if err != nil {
		return nil, fmt.Errorf("clone stored session: %w", err)
	}
	var clone StoredSession
	if err := json.Unmarshal(data, &clone); err != nil {
		return nil, fmt.Errorf("clone stored session: %w", err)
	}
	return &clone, nil
}
