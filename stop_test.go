package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// stopsWithin sets SHUTDOWN_WAIT for a test.
func stopsWithin(t *testing.T, wait time.Duration) {
	t.Helper()
	before := SHUTDOWN_WAIT
	SHUTDOWN_WAIT = wait
	t.Cleanup(func() { SHUTDOWN_WAIT = before })
}

// A stop does not wait for whoever reads an empty stream: they are answered at once, and
// the process ends well. Catches a stop cut short by every consumer that waits.
func TestAStopAnswersWhoeverWaits(t *testing.T) {
	stopsWithin(t, 5*time.Second)
	m, session := pullHarness(t)
	path := filepath.Join(t.TempDir(), "bridge.sock")
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	ended := make(chan error, 1)
	go func() {
		ended <- NewServer(&Config{BridgeToken: "t", ListenAddr: "unix:" + path}, m, waLog.Noop).Serve(ctx)
	}()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if _, err := os.Stat(path); err == nil {
			break
		}
	}
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", path)
	}}}
	answered := make(chan string, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://bridge/sessions/"+session.key().String()+"/pull", strings.NewReader(`{"wait": 25}`))
		req.Header.Set("Authorization", "Bearer t")
		resp, err := client.Do(req)
		if err != nil {
			answered <- err.Error()
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		answered <- resp.Status + " " + string(body)
	}()
	time.Sleep(100 * time.Millisecond) // it waits by now

	began := time.Now()
	stop()
	if err := <-ended; err != nil || time.Since(began) > 2*time.Second {
		t.Errorf("the server ended after %s: %v", time.Since(began), err)
	}
	if said := <-answered; !strings.HasPrefix(said, "200 OK") || !strings.Contains(said, `"items":[]`) {
		t.Errorf("whoever waited is answered %s", said)
	}
}

// A process that stops closes its sessions' links and says so where it is kept, writes
// what it still had of their chats, and connects none again. Catches a consumer that
// reads a session as connected for as long as the bridge is down.
func TestAStopClosesTheSessions(t *testing.T) {
	m, session := pullHarness(t)
	m.wire = func(*Session) waWire { return &fakeWire{} }
	m.connect = func(*Session) error { t.Error("a session connected again"); return nil }
	ctx := context.Background()
	if _, err := m.admit(session, sighting{chat: anaJID, line: lineTraffic, at: roomAt}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.admit(session, sighting{chat: anaJID, line: lineTraffic, at: roomAt.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}

	m.Stop()

	if got := wordsOf(t, m.stream, session.key().String()); !reflect.DeepEqual(got, []string{"disconnected/org"}) {
		t.Errorf("a stop says %v", got)
	}
	var last int64
	if err := m.store.DB.QueryRowContext(ctx, `select last_activity from bridge_chats where session = $1 and chat = $2`,
		session.key().String(), anaJID.User).Scan(&last); err != nil || last != roomAt.Add(time.Hour).UnixMilli() {
		t.Errorf("the chat's last activity is kept as %d (%v)", last, err)
	}
	if err := m.connectSession(session); err == nil {
		t.Error("a session may connect once the bridge stops")
	}
}

// A bridge that stops waits for a receiver a moment and no longer: what it was sent stays
// owed. Catches a stop that hangs on a receiver, or loses what it cut.
func TestAStopDoesNotHangOnAReceiver(t *testing.T) {
	stopsWithin(t, 100*time.Millisecond)
	m, _ := pullHarness(t)
	posted, hang := make(chan struct{}, 1), make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		posted <- struct{}{}
		<-hang
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer slow.Close()
	defer m.outbox.Close()
	defer close(hang)
	session := &Session{Address: "5491100002222", OrganizationID: "org", Delivery: deliveryPush, WebhookURL: slow.URL, receiver: m.openbsp.at(slow.URL)}
	if err := m.outbox.Deliver(session, batchOf("a")); err != nil {
		t.Fatal(err)
	}
	<-posted

	began := time.Now()
	m.Stop()
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("a stop took %s", took)
	}
	var owed int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed); err != nil || owed != 1 {
		t.Errorf("a post cut short leaves %d rows (%v)", owed, err)
	}
}
