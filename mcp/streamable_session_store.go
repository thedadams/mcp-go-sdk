// Copyright 2025 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.

package mcp

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
)

type restoreCall struct {
	ready  chan struct{}
	info   *sessionInfo
	status int
	msg    string
}

func (h *StreamableHTTPHandler) lookupStoredSession(w http.ResponseWriter, req *http.Request, sessionID string) (*sessionInfo, bool) {
	h.mu.Lock()
	if info := h.sessions[sessionID]; info != nil {
		h.mu.Unlock()
		return checkSessionUser(w, req, info)
	}
	if call := h.restores[sessionID]; call != nil {
		h.mu.Unlock()
		select {
		case <-call.ready:
			if call.info == nil {
				http.Error(w, call.msg, call.status)
				return nil, false
			}
			return checkSessionUser(w, req, call.info)
		case <-req.Context().Done():
			return nil, false
		}
	}
	call := &restoreCall{ready: make(chan struct{})}
	h.restores[sessionID] = call
	h.mu.Unlock()

	call.info, call.status, call.msg = h.restoreSession(req, sessionID)
	h.mu.Lock()
	delete(h.restores, sessionID)
	close(call.ready)
	h.mu.Unlock()
	if call.info == nil {
		http.Error(w, call.msg, call.status)
		return nil, false
	}
	return checkSessionUser(w, req, call.info)
}

func checkSessionUser(w http.ResponseWriter, req *http.Request, info *sessionInfo) (*sessionInfo, bool) {
	if info.userID != "" {
		tokenInfo := auth.TokenInfoFromContext(req.Context())
		if tokenInfo == nil || tokenInfo.UserID != info.userID {
			http.Error(w, "session user mismatch", http.StatusForbidden)
			return nil, false
		}
	}
	return info, true
}

func (h *StreamableHTTPHandler) restoreSession(req *http.Request, sessionID string) (*sessionInfo, int, string) {
	stored, err := h.opts.SessionStore.Load(req.Context(), sessionID)
	if err != nil {
		if errors.Is(err, ErrSessionMissing) {
			return nil, http.StatusNotFound, "session not found"
		}
		h.opts.Logger.Error("failed to load durable session", "session_id", sessionID, "error", err)
		return nil, http.StatusInternalServerError, "failed to load session"
	}
	if stored == nil {
		return nil, http.StatusNotFound, "session not found"
	}
	if stored.UserID != "" {
		tokenInfo := auth.TokenInfoFromContext(req.Context())
		if tokenInfo == nil || tokenInfo.UserID != stored.UserID {
			return nil, http.StatusForbidden, "session user mismatch"
		}
	}

	server := h.getServer(req)
	if server == nil {
		return nil, http.StatusBadRequest, "no server available"
	}
	transport := &StreamableServerTransport{
		SessionID:    sessionID,
		Stateless:    false,
		EventStore:   h.opts.EventStore,
		jsonResponse: h.opts.JSONResponse,
		logger:       h.opts.Logger,
	}
	connectOpts := &ServerSessionOptions{
		State:        &stored.State,
		persistState: h.persistSessionState(sessionID, stored.UserID),
		onClose: func() {
			h.evictLocalSession(sessionID, transport)
		},
	}
	session, err := connectStreamable(req.Context(), server, transport, connectOpts)
	if err != nil {
		h.opts.Logger.Error("failed to restore durable session", "session_id", sessionID, "error", err)
		return nil, http.StatusInternalServerError, "failed connection"
	}
	info := &sessionInfo{session: session, transport: transport, userID: stored.UserID}

	h.mu.Lock()
	if existing := h.sessions[sessionID]; existing != nil {
		h.mu.Unlock()
		info.stopTimer()
		session.Close()
		return existing, 0, ""
	}
	h.sessions[sessionID] = info
	h.mu.Unlock()
	h.startSessionTimer(sessionID, info)
	return info, 0, ""
}

func (h *StreamableHTTPHandler) persistSessionState(sessionID, userID string) func(context.Context, ServerSessionState) error {
	return func(ctx context.Context, state ServerSessionState) error {
		err := h.opts.SessionStore.Store(ctx, sessionID, &StoredSession{State: state, UserID: userID})
		if err != nil {
			h.opts.Logger.Error("failed to persist durable session", "session_id", sessionID, "error", err)
			return errors.New("failed to persist session state")
		}
		return nil
	}
}

func (h *StreamableHTTPHandler) evictLocalSession(sessionID string, transport *StreamableServerTransport) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if info := h.sessions[sessionID]; info != nil && info.transport == transport {
		info.stopTimer()
		delete(h.sessions, sessionID)
		if h.onTransportDeletion != nil {
			h.onTransportDeletion(sessionID)
		}
	}
}

func (h *StreamableHTTPHandler) startSessionTimer(sessionID string, info *sessionInfo) {
	if h.opts.SessionTimeout <= 0 {
		return
	}
	info.timerMu.Lock()
	defer info.timerMu.Unlock()
	info.timeout = h.opts.SessionTimeout
	info.timer = time.AfterFunc(info.timeout, func() {
		h.mu.Lock()
		current := h.sessions[sessionID] == info
		h.mu.Unlock()
		if !current {
			return
		}
		if h.opts.SessionStore != nil {
			if err := h.opts.SessionStore.Delete(context.Background(), sessionID); err != nil {
				h.opts.Logger.Error("failed to delete timed out durable session", "session_id", sessionID, "error", err)
			}
		}
		info.session.Close()
	})
}
