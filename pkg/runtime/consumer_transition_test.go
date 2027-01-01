package runtime_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type hostTransfer struct {
	mode                     string
	t                        *testing.T
	mu                       sync.Mutex
	socket, dropped, lostAck net.Conn
	request                  string
	ack                      [32]byte
	recovered, confirmed     bool
	gate                     *hostReadGate
}

type hostReadGate struct {
	waiting chan struct{}
	release chan struct{}
	status  chan int
}

func (p *hostTransfer) server(next http.Handler) *httptest.Server {
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn := r.Context().Value(batchConnection{}).(net.Conn)
		path := r.URL.Path
		if path == "/api/v1/agent-runtime/ws" {
			p.mu.Lock()
			p.socket = conn
			if p.dropped != nil && conn != p.dropped {
				p.recovered = true
			}
			p.mu.Unlock()
		}
		if p.mode == "pull" && strings.HasSuffix(path, "/result") {
			p.mu.Lock()
			if p.dropped == nil {
				p.dropped = conn
				p.request = path
				p.mu.Unlock()
				_ = conn.Close()
				return
			}
			if path == p.request && p.dropped != conn {
				p.recovered = true
			}
			p.mu.Unlock()
		}
		if strings.HasSuffix(path, "/readonly-inputs") && p.input(conn, w, r, next) {
			return
		}
		next.ServeHTTP(w, r)
	}))
	s.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		return context.WithValue(ctx, batchConnection{}, c)
	}
	s.Start()
	return s
}

func (p *hostTransfer) input(conn net.Conn, w http.ResponseWriter, r *http.Request, next http.Handler) bool {
	var msg struct {
		Action string
		Index  int
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	_ = r.Body.Close()
	if err != nil || json.Unmarshal(raw, &msg) != nil {
		p.t.Error("unreadable synthetic range request")
		w.WriteHeader(400)
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if msg.Action == "ack" && msg.Index == 0 {
		p.mu.Lock()
		if p.lostAck == nil {
			p.lostAck = conn
			p.ack = sha256.Sum256(raw)
			p.mu.Unlock()
			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, r)
			if rec.Code != 200 {
				p.t.Errorf("first actual acknowledgment got %d", rec.Code)
			}
			_ = conn.Close()
			return true
		}
		if conn != p.lostAck && sha256.Sum256(raw) == p.ack {
			p.confirmed = true
		}
		p.mu.Unlock()
	}
	if msg.Action != "read" || msg.Index != 1 {
		return false
	}
	p.mu.Lock()
	gate := p.gate
	p.gate = nil
	p.mu.Unlock()
	if gate == nil {
		return false
	}
	close(gate.waiting)
	select {
	case <-gate.release:
	case <-time.After(18 * time.Second):
		p.t.Error("no authority transition before next range")
		w.WriteHeader(500)
		return true
	}
	rec := httptest.NewRecorder()
	next.ServeHTTP(rec, r)
	gate.status <- rec.Code
	for key, values := range rec.Header() {
		w.Header()[key] = values
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
	return true
}

func (p *hostTransfer) interrupt() {
	p.t.Helper()
	if p.mode != "ws" {
		return
	}
	p.mu.Lock()
	conn := p.socket
	p.dropped = conn
	p.mu.Unlock()
	require.NotNil(p.t, conn)
	require.NoError(p.t, conn.Close())
}

func (p *hostTransfer) connected() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dropped != nil && p.recovered && (p.mode == "ws") == (p.socket != nil)
}

func (p *hostTransfer) acknowledged() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lostAck != nil && p.confirmed
}

func (p *hostTransfer) pauseFile() *hostReadGate {
	gate := &hostReadGate{waiting: make(chan struct{}), release: make(chan struct{}), status: make(chan int, 1)}
	p.mu.Lock()
	p.gate = gate
	p.mu.Unlock()
	return gate
}

func (p *hostTransfer) stopNextRange(f *nextSessionWeb, observer string, requests <-chan sessionJSON) sessionJSON {
	t := p.t
	t.Helper()
	text := "check this file"
	file := []byte("non-deliverable after departure")
	id := f.uploadMaterial(file, "text/plain")
	proposal := f.proposeFiles(text, id)
	gate := p.pauseFile()
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	defer release()
	turn := f.adoptFiles(proposal)
	f.workerFixture.wake.WakeDispatch(f.agent.id)
	select {
	case <-gate.waiting:
	case <-time.After(15 * time.Second):
		t.Fatal("host never attempted the second input")
	}
	f.leave(f.observer, observer)
	release()
	select {
	case code := <-gate.status:
		require.Contains(t, []int{403, 409}, code)
	case <-time.After(5 * time.Second):
		t.Fatal("unresolved interrupted read")
	}
	f.deny(f.next(f.observer, "GET", f.path()+"/materials/"+id, nil, nil))
	require.Equal(t, file, f.material(f.proposer, id))
	items := f.view(f.owner, f.path()+"/input-status/"+turn)["items"].([]any)
	require.Len(t, items, 2)
	require.EqualValues(t, len(text), items[0].(sessionJSON)["confirmed_bytes"])
	bytes := items[1].(sessionJSON)["authorized_bytes"]
	require.Zero(t, bytes)
	require.Equal(t, 1, f.count(`SELECT count(*) FROM run_attempts a JOIN work_session_turns t ON a.run_id=t.run_id WHERE t.id=$1`, turn))
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND revoked_at IS NOT NULL`, turn))
	require.Eventually(t, func() bool {
		var closed bool
		return f.pool.QueryRow(t.Context(), `SELECT r.dispatch_state='terminal' AND r.status IN ('failed','canceled') AND r.active_attempt_id IS NULL
			FROM work_session_executions e JOIN runs r ON r.id=e.run_id WHERE e.turn_id=$1 AND e.revoked_at IS NOT NULL`, turn).Scan(&closed) == nil && closed
	}, 15*time.Second, 50*time.Millisecond)
	require.Empty(t, requests)
	return sessionJSON{"closed_attempt": true, "withheld": true, "unapproved_calls": len(requests), "revoked_bytes": bytes, "independent": true, "revoked": true}
}

func (p *hostTransfer) record(binary, host, protocol string, fields sessionJSON) {
	p.t.Helper()
	require.True(p.t, p.connected())
	require.False(p.t, p.t.Failed())
	if filepath.Base(binary) == strings.ToLower(host)+"host" {
		binary += ".test"
	}
	build, err := buildinfo.ReadFile(binary)
	require.NoError(p.t, err)
	for _, dep := range build.Deps {
		if dep.Path != "github.com/OpenLinker-ai/openlinker-go" {
			continue
		}
		require.Nil(p.t, dep.Replace)
		require.NotEmpty(p.t, dep.Version)
		fields["mode"] = "workspace"
		if dep.Version != "(devel)" {
			require.NotEmpty(p.t, dep.Sum)
			fields["mode"] = "isolated"
		}
	}
	require.Contains(p.t, fields, "mode")
	fields["consumer"] = strings.ToLower(host)
	fields["protocol"] = protocol
	fields["transport"] = p.mode
	fields["reconnected"] = p.connected()
	data, err := json.Marshal(fields)
	require.NoError(p.t, err)
	p.t.Logf("consumer_transition=%s", data)
}
