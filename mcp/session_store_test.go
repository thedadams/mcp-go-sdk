// Copyright 2025 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.

//lint:file-ignore SA1019 tests exercise deprecated logging APIs.

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/internal/jsonrpc2"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

type recordingSessionStore struct {
	base MemorySessionStore

	mu        sync.Mutex
	loads     int
	stores    int
	deletes   int
	loadErr   error
	storeErr  error
	deleteErr error
}

func (s *recordingSessionStore) Load(ctx context.Context, sessionID string) (*StoredSession, error) {
	s.mu.Lock()
	s.loads++
	err := s.loadErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.base.Load(ctx, sessionID)
}

func (s *recordingSessionStore) Store(ctx context.Context, sessionID string, session *StoredSession) error {
	s.mu.Lock()
	s.stores++
	err := s.storeErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.base.Store(ctx, sessionID, session)
}

func (s *recordingSessionStore) Delete(ctx context.Context, sessionID string) error {
	s.mu.Lock()
	s.deletes++
	err := s.deleteErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.base.Delete(ctx, sessionID)
}

func (s *recordingSessionStore) counts() (loads, stores, deletes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loads, s.stores, s.deletes
}

func (s *recordingSessionStore) setErrors(load, store, delete error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loadErr = load
	s.storeErr = store
	s.deleteErr = delete
}

func TestMemorySessionStoreCopiesState(t *testing.T) {
	ctx := context.Background()
	store := new(MemorySessionStore)
	original := &StoredSession{
		State: ServerSessionState{InitializeParams: &InitializeParams{
			ProtocolVersion: protocolVersion20251125,
			ClientInfo:      &Implementation{Name: "original", Version: "1"},
		}},
		UserID: "user",
	}
	if err := store.Store(ctx, "session", original); err != nil {
		t.Fatal(err)
	}
	original.State.InitializeParams.ClientInfo.Name = "mutated"
	loaded, err := store.Load(ctx, "session")
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.State.InitializeParams.ClientInfo.Name; got != "original" {
		t.Fatalf("loaded client name = %q, want original", got)
	}
	loaded.State.InitializeParams.ClientInfo.Name = "also-mutated"
	reloaded, err := store.Load(ctx, "session")
	if err != nil {
		t.Fatal(err)
	}
	if got := reloaded.State.InitializeParams.ClientInfo.Name; got != "original" {
		t.Fatalf("reloaded client name = %q, want original", got)
	}
	if err := store.Delete(ctx, "session"); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, "session"); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
	if _, err := store.Load(ctx, "session"); !errors.Is(err, ErrSessionMissing) {
		t.Fatalf("Load after Delete error = %v, want ErrSessionMissing", err)
	}
}

func TestStreamableDurableSessionRestoration(t *testing.T) {
	ctx := context.Background()
	store := new(recordingSessionStore)
	handlerA := newDurableTestHandler(store, 0, nil)
	serverA := httptest.NewServer(handlerA)
	defer serverA.Close()

	resp := durableRPC(t, ctx, serverA.URL, "", "", 1, methodInitialize, &InitializeParams{
		ProtocolVersion: protocolVersion20251125,
		ClientInfo:      &Implementation{Name: "legacy-client", Version: "1"},
	})
	sessionID := resp.Header.Get(sessionIDHeader)
	requireStatus(t, resp, http.StatusOK)
	if sessionID == "" {
		t.Fatal("initialize response has no session ID")
	}
	requireStatus(t, durableRPC(t, ctx, serverA.URL, sessionID, "", 0, notificationInitialized, &InitializedParams{}), http.StatusAccepted)
	debugLevel := LoggingLevel("debug")
	requireStatus(t, durableRPC(t, ctx, serverA.URL, sessionID, "", 2, methodSetLevel, &SetLoggingLevelParams{Level: debugLevel}), http.StatusOK)

	stored, err := store.Load(ctx, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State.InitializeParams == nil || stored.State.InitializeParams.ClientInfo.Name != "legacy-client" {
		t.Fatalf("stored InitializeParams = %#v", stored.State.InitializeParams)
	}
	if stored.State.InitializedParams == nil {
		t.Fatal("stored InitializedParams is nil")
	}
	if stored.State.LogLevel != debugLevel {
		t.Fatalf("stored LogLevel = %q, want %q", stored.State.LogLevel, debugLevel)
	}
	closeA := evictTestSession(handlerA, sessionID)
	defer closeA()

	handlerB := newDurableTestHandler(store, 0, nil)
	serverB := httptest.NewServer(handlerB)
	defer serverB.Close()
	requireStatus(t, durableRPC(t, ctx, serverB.URL, sessionID, "", 3, methodPing, &PingParams{}), http.StatusOK)

	handlerB.mu.Lock()
	restored := handlerB.sessions[sessionID]
	handlerB.mu.Unlock()
	if restored == nil {
		t.Fatal("session was not cached by handler B")
	}
	restored.session.mu.Lock()
	state := restored.session.state
	restored.session.mu.Unlock()
	if state.InitializeParams == nil || state.InitializedParams == nil || state.LogLevel != debugLevel {
		t.Fatalf("restored state = %#v", state)
	}
}

func TestStreamableDurableSessionAuthentication(t *testing.T) {
	ctx := context.Background()
	store := new(recordingSessionStore)
	handlerA := newDurableTestHandler(store, 0, nil)
	authA := durableAuthHandler(handlerA)
	serverA := httptest.NewServer(authA)
	defer serverA.Close()

	resp := durableRPC(t, ctx, serverA.URL, "", "user1", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
	sessionID := resp.Header.Get(sessionIDHeader)
	requireStatus(t, resp, http.StatusOK)
	stored, err := store.Load(ctx, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.UserID != "user1" {
		t.Fatalf("stored UserID = %q, want user1", stored.UserID)
	}
	closeA := evictTestSession(handlerA, sessionID)
	defer closeA()

	handlerB := newDurableTestHandler(store, 0, nil)
	unauthenticatedB := httptest.NewServer(handlerB)
	defer unauthenticatedB.Close()
	requireStatus(t, durableRPC(t, ctx, unauthenticatedB.URL, sessionID, "", 2, methodPing, &PingParams{}), http.StatusForbidden)

	authenticatedB := httptest.NewServer(durableAuthHandler(handlerB))
	defer authenticatedB.Close()
	requireStatus(t, durableRPC(t, ctx, authenticatedB.URL, sessionID, "user2", 3, methodPing, &PingParams{}), http.StatusForbidden)
	requireStatus(t, durableRPC(t, ctx, authenticatedB.URL, sessionID, "user1", 4, methodPing, &PingParams{}), http.StatusOK)
}

func TestStreamableDurableSessionErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("nil store and missing record", func(t *testing.T) {
		handler := newDurableTestHandler(nil, 0, nil)
		server := httptest.NewServer(handler)
		defer server.Close()
		resp := durableRPC(t, ctx, server.URL, "missing", "", 1, methodPing, &PingParams{})
		body := requireStatus(t, resp, http.StatusNotFound)
		if body != "session not found\n" {
			t.Fatalf("body = %q, want exact session-not-found response", body)
		}

		withStore := newDurableTestHandler(new(recordingSessionStore), 0, nil)
		server2 := httptest.NewServer(withStore)
		defer server2.Close()
		resp = durableRPC(t, ctx, server2.URL, "missing", "", 2, methodPing, &PingParams{})
		body = requireStatus(t, resp, http.StatusNotFound)
		if body != "session not found\n" {
			t.Fatalf("stored miss body = %q, want exact session-not-found response", body)
		}
	})

	t.Run("load failure", func(t *testing.T) {
		store := new(recordingSessionStore)
		store.setErrors(errors.New("backend-secret"), nil, nil)
		server := httptest.NewServer(newDurableTestHandler(store, 0, nil))
		defer server.Close()
		resp := durableRPC(t, ctx, server.URL, "session", "", 1, methodPing, &PingParams{})
		body := requireStatus(t, resp, http.StatusInternalServerError)
		if strings.Contains(body, "backend-secret") {
			t.Fatalf("response leaked backend error: %q", body)
		}
	})

	t.Run("store failure", func(t *testing.T) {
		store := new(recordingSessionStore)
		store.setErrors(nil, errors.New("backend-secret"), nil)
		handler := newDurableTestHandler(store, 0, nil)
		server := httptest.NewServer(handler)
		defer server.Close()
		resp := durableRPC(t, ctx, server.URL, "", "", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
		body := requireStatus(t, resp, http.StatusOK)
		if !strings.Contains(body, `"error"`) {
			t.Fatalf("initialize unexpectedly succeeded: %s", body)
		}
		if strings.Contains(body, "backend-secret") {
			t.Fatalf("response leaked backend error: %q", body)
		}
		_, _, deletes := store.counts()
		if deletes != 1 {
			t.Fatalf("Delete calls = %d, want 1", deletes)
		}
		if len(handler.sessions) != 0 {
			t.Fatalf("handler retained %d failed sessions", len(handler.sessions))
		}
	})

	t.Run("state mutation failure", func(t *testing.T) {
		store := new(recordingSessionStore)
		handler := newDurableTestHandler(store, 0, nil)
		server := httptest.NewServer(handler)
		defer server.Close()
		resp := durableRPC(t, ctx, server.URL, "", "", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
		sessionID := resp.Header.Get(sessionIDHeader)
		requireStatus(t, resp, http.StatusOK)

		store.setErrors(nil, errors.New("backend-secret"), nil)
		body := requireStatus(t, durableRPC(t, ctx, server.URL, sessionID, "", 2, methodSetLevel, &SetLoggingLevelParams{Level: LoggingLevel("debug")}), http.StatusOK)
		if !strings.Contains(body, `"error"`) {
			t.Fatalf("state mutation unexpectedly succeeded: %s", body)
		}
		if strings.Contains(body, "backend-secret") {
			t.Fatalf("response leaked backend error: %q", body)
		}
		stored, err := store.Load(ctx, sessionID)
		if err != nil {
			t.Fatal(err)
		}
		if stored.State.LogLevel != "" {
			t.Fatalf("durable LogLevel = %q, want unchanged", stored.State.LogLevel)
		}
		handler.mu.Lock()
		info := handler.sessions[sessionID]
		handler.mu.Unlock()
		info.session.mu.Lock()
		logLevel := info.session.state.LogLevel
		info.session.mu.Unlock()
		if logLevel != "" {
			t.Fatalf("in-memory LogLevel = %q, want unchanged", logLevel)
		}
	})
}

func TestStreamableDurableSessionDelete(t *testing.T) {
	ctx := context.Background()
	store := new(recordingSessionStore)
	handlerA := newDurableTestHandler(store, 0, nil)
	serverA := httptest.NewServer(handlerA)
	defer serverA.Close()
	resp := durableRPC(t, ctx, serverA.URL, "", "", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
	sessionID := resp.Header.Get(sessionIDHeader)
	requireStatus(t, resp, http.StatusOK)
	closeA := evictTestSession(handlerA, sessionID)
	defer closeA()

	handlerB := newDurableTestHandler(store, 0, nil)
	serverB := httptest.NewServer(handlerB)
	defer serverB.Close()
	requireStatus(t, durableRPC(t, ctx, serverB.URL, sessionID, "", 2, methodPing, &PingParams{}), http.StatusOK)

	store.setErrors(nil, nil, errors.New("backend-secret"))
	deleteResp := durableDelete(t, ctx, serverB.URL, sessionID)
	body := requireStatus(t, deleteResp, http.StatusInternalServerError)
	if strings.Contains(body, "backend-secret") {
		t.Fatalf("response leaked backend error: %q", body)
	}
	requireStatus(t, durableRPC(t, ctx, serverB.URL, sessionID, "", 3, methodPing, &PingParams{}), http.StatusOK)

	store.setErrors(nil, nil, nil)
	requireStatus(t, durableDelete(t, ctx, serverB.URL, sessionID), http.StatusNoContent)
	if _, err := store.Load(ctx, sessionID); !errors.Is(err, ErrSessionMissing) {
		t.Fatalf("Load after DELETE error = %v, want ErrSessionMissing", err)
	}
	handlerC := newDurableTestHandler(store, 0, nil)
	serverC := httptest.NewServer(handlerC)
	defer serverC.Close()
	requireStatus(t, durableRPC(t, ctx, serverC.URL, sessionID, "", 4, methodPing, &PingParams{}), http.StatusNotFound)
}

func TestStreamableDurableSessionConcurrentRestore(t *testing.T) {
	ctx := context.Background()
	store := new(recordingSessionStore)
	handlerA := newDurableTestHandler(store, 0, nil)
	serverA := httptest.NewServer(handlerA)
	defer serverA.Close()
	resp := durableRPC(t, ctx, serverA.URL, "", "", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
	sessionID := resp.Header.Get(sessionIDHeader)
	requireStatus(t, resp, http.StatusOK)
	closeA := evictTestSession(handlerA, sessionID)
	defer closeA()
	store.mu.Lock()
	store.loads = 0
	store.mu.Unlock()

	handlerB := newDurableTestHandler(store, 0, nil)
	serverB := httptest.NewServer(handlerB)
	defer serverB.Close()
	const requests = 12
	var wg sync.WaitGroup
	for i := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := durableRPCRequest(ctx, serverB.URL, sessionID, "", int64(i+2), methodPing, &PingParams{})
			if err != nil {
				t.Errorf("ping: %v", err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				t.Errorf("ping status = %d, want 200; body: %s", resp.StatusCode, body)
			}
		}()
	}
	wg.Wait()
	loads, _, _ := store.counts()
	if loads != 1 {
		t.Fatalf("Load calls = %d, want 1", loads)
	}
	handlerB.mu.Lock()
	localSessions := len(handlerB.sessions)
	handlerB.mu.Unlock()
	if localSessions != 1 {
		t.Fatalf("handler B sessions = %d, want 1", localSessions)
	}
}

func TestStreamableDurableSessionTimeout(t *testing.T) {
	ctx := context.Background()
	store := new(recordingSessionStore)
	handler := newDurableTestHandler(store, 30*time.Millisecond, nil)
	server := httptest.NewServer(handler)
	defer server.Close()
	resp := durableRPC(t, ctx, server.URL, "", "", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
	sessionID := resp.Header.Get(sessionIDHeader)
	requireStatus(t, resp, http.StatusOK)

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := store.Load(ctx, sessionID)
		if errors.Is(err, ErrSessionMissing) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for durable session deletion")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStreamableStatelessIgnoresSessionStore(t *testing.T) {
	ctx := context.Background()
	store := new(recordingSessionStore)
	handler := NewStreamableHTTPHandler(func(*http.Request) *Server {
		return NewServer(testImpl, nil)
	}, &StreamableHTTPOptions{Stateless: true, JSONResponse: true, SessionStore: store})
	server := httptest.NewServer(handler)
	defer server.Close()
	requireStatus(t, durableRPC(t, ctx, server.URL, "ignored", "", 1, methodPing, &PingParams{}), http.StatusOK)
	loads, stores, deletes := store.counts()
	if loads != 0 || stores != 0 || deletes != 0 {
		t.Fatalf("SessionStore calls = (%d, %d, %d), want all zero", loads, stores, deletes)
	}
}

func TestStreamableDurableSessionEventReplay(t *testing.T) {
	ctx := context.Background()
	sessionStore := new(recordingSessionStore)
	eventStore := NewMemoryEventStore(nil)
	handlerA := newDurableTestHandler(sessionStore, 0, eventStore)
	serverA := httptest.NewServer(handlerA)
	defer serverA.Close()
	resp := durableRPC(t, ctx, serverA.URL, "", "", 1, methodInitialize, &InitializeParams{ProtocolVersion: protocolVersion20251125})
	sessionID := resp.Header.Get(sessionIDHeader)
	requireStatus(t, resp, http.StatusOK)
	closeA := evictTestSession(handlerA, sessionID)
	defer closeA()

	const streamID = "replay"
	if err := eventStore.Open(ctx, sessionID, streamID); err != nil {
		t.Fatal(err)
	}
	if err := eventStore.Append(ctx, sessionID, streamID, []byte(`{"first":true}`)); err != nil {
		t.Fatal(err)
	}
	if err := eventStore.Append(ctx, sessionID, streamID, []byte(`{"second":true}`)); err != nil {
		t.Fatal(err)
	}

	handlerB := newDurableTestHandler(sessionStore, 0, eventStore)
	serverB := httptest.NewServer(handlerB)
	defer serverB.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, serverB.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set(sessionIDHeader, sessionID)
	req.Header.Set(lastEventIDHeader, formatEventID(streamID, 0))
	replayResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body := requireStatus(t, replayResp, http.StatusOK)
	if !strings.Contains(body, "id: replay_1") || !strings.Contains(body, `data: {"second":true}`) {
		t.Fatalf("replay body = %q, want second shared event", body)
	}
}

func newDurableTestHandler(store SessionStore, timeout time.Duration, eventStore EventStore) *StreamableHTTPHandler {
	server := NewServer(testImpl, nil)
	return NewStreamableHTTPHandler(func(*http.Request) *Server { return server }, &StreamableHTTPOptions{
		JSONResponse:   true,
		SessionStore:   store,
		SessionTimeout: timeout,
		EventStore:     eventStore,
	})
}

func durableAuthHandler(next http.Handler) http.Handler {
	verifier := func(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
		return &auth.TokenInfo{UserID: token, Expiration: time.Now().Add(time.Hour)}, nil
	}
	return auth.RequireBearerToken(verifier, nil)(next)
}

func durableRPC(t *testing.T, ctx context.Context, endpoint, sessionID, userID string, id int64, method string, params any) *http.Response {
	t.Helper()
	resp, err := durableRPCRequest(ctx, endpoint, sessionID, userID, id, method, params)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func durableRPCRequest(ctx context.Context, endpoint, sessionID, userID string, id int64, method string, params any) (*http.Response, error) {
	msg := &jsonrpc.Request{Method: method}
	if id != 0 {
		msg.ID = jsonrpc2.Int64ID(id)
	}
	if params != nil {
		msg.Params, _ = json.Marshal(params)
	}
	data, err := jsonrpc2.EncodeMessage(msg)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if sessionID != "" {
		req.Header.Set(sessionIDHeader, sessionID)
	}
	if userID != "" {
		req.Header.Set("Authorization", "Bearer "+userID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func durableDelete(t *testing.T, ctx context.Context, endpoint, sessionID string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(sessionIDHeader, sessionID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func requireStatus(t *testing.T, resp *http.Response, want int) string {
	t.Helper()
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != want {
		t.Fatalf("status = %d, want %d; body: %s", resp.StatusCode, want, body)
	}
	return string(body)
}

func evictTestSession(handler *StreamableHTTPHandler, sessionID string) func() {
	handler.mu.Lock()
	info := handler.sessions[sessionID]
	delete(handler.sessions, sessionID)
	handler.mu.Unlock()
	return func() {
		if info != nil {
			info.session.Close()
		}
	}
}

var _ SessionStore = (*recordingSessionStore)(nil)
