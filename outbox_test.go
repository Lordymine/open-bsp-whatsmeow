package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// A receiver that answers each post with the next status in its script (200 once the
// script runs out) and keeps the external ids of every batch it was sent, in order. A
// batch named in always gets that status every time, script or not.
type scriptedReceiver struct {
	mu     sync.Mutex
	script []int
	always map[string]int
	posts  []string
	server *httptest.Server
}

func newScriptedReceiver(t *testing.T, script ...int) *scriptedReceiver {
	r := &scriptedReceiver{script: script}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var batch WebhookBatch
		_ = json.Unmarshal(body, &batch)

		r.mu.Lock()
		r.posts = append(r.posts, batch.Messages[0].ExternalID)
		status := http.StatusOK
		if fixed, ok := r.always[batch.Messages[0].ExternalID]; ok {
			status = fixed
		} else if len(r.script) > 0 {
			status, r.script = r.script[0], r.script[1:]
		}
		r.mu.Unlock()

		w.WriteHeader(status)
	}))
	t.Cleanup(r.server.Close)
	return r
}

func (r *scriptedReceiver) received() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.posts...)
}

func testOutbox(t *testing.T) (*Outbox, *Store) {
	t.Helper()
	backoff, window, fault := DELIVERY_BACKOFF, DELIVERY_WINDOW, FAULT_WINDOW
	DELIVERY_BACKOFF = []time.Duration{time.Millisecond}
	t.Cleanup(func() { DELIVERY_BACKOFF, DELIVERY_WINDOW, FAULT_WINDOW = backoff, window, fault })

	st, err := OpenStore(context.Background(),
		"file:"+filepath.Join(t.TempDir(), "bridge.db"), waLog.Noop)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { st.DB.Close() })
	o := NewOutbox(st.DB, NewOpenBSP(&Config{BridgeToken: "t"}), waLog.Noop)
	t.Cleanup(o.Close) // before the knobs are put back and the store closes
	return o, st
}

func sessionFor(o *Outbox, r *scriptedReceiver) *Session {
	return &Session{Address: "5491100000000", how: contract1(o.openbsp, r.server.URL)}
}

// contract1 is contract 1's push to the receiver at url.
func contract1(openbsp *OpenBSP, url string) delivery {
	return delivery{receiver: openbsp.at(url), base: url}
}

func batchOf(id string) WebhookBatch {
	return WebhookBatch{
		OrganizationAddress: "5491100000000",
		Messages:            []WebhookMessage{{ExternalID: id}},
	}
}

// waitFor polls until the receiver has seen want posts and the outbox is empty.
func waitFor(t *testing.T, st *Store, r *scriptedReceiver, want int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var owed int
		if err := st.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		if got := r.received(); len(got) >= want && owed == 0 {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("receiver saw %v, want %d posts and an empty outbox", r.received(), want)
	return nil
}

func assertPosts(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("posts = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("posts = %v, want %v", got, want)
		}
	}
}

// A batch the receiver could not take yet waits out its own backoff, and the ones
// behind it go on meanwhile.
func TestOutboxDeliversPastABatchItCannotPostYet(t *testing.T) {
	o, st := testOutbox(t)
	DELIVERY_BACKOFF = []time.Duration{50 * time.Millisecond}
	r := newScriptedReceiver(t)
	r.always = map[string]int{"a": http.StatusServiceUnavailable}
	session := sessionFor(o, r)

	for _, id := range []string{"a", "b", "c"} {
		if err := o.Deliver(session, batchOf(id)); err != nil {
			t.Fatalf("Deliver %s: %v", id, err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for len(r.received()) < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	assertPosts(t, r.received()[:3], "a", "b", "c")

	r.mu.Lock()
	delete(r.always, "a")
	r.mu.Unlock()

	got := waitFor(t, st, r, 4)
	if got[len(got)-1] != "a" {
		t.Fatalf("posts = %v, want a delivered last, once the receiver takes it", got)
	}
}

// Once a receiver that was out takes a batch, the ones that failed meanwhile come at once,
// oldest first, before the ones that came after. Catches the newest messages of an outage
// read before the ones they follow, and the held ones shuffled by what is left of each
// one's wait.
func TestWhatAnOutageHeldComesInItsOrder(t *testing.T) {
	o, st := testOutbox(t)
	DELIVERY_BACKOFF = []time.Duration{0, time.Hour} // each is posted twice, and then waits
	r := newScriptedReceiver(t)
	r.always = map[string]int{"1": 503, "2": 503, "3": 503, "4": 503, "5": 503}
	session := sessionFor(o, r)
	deliver := func(ids ...string) {
		t.Helper()
		for _, id := range ids {
			if err := o.Deliver(session, batchOf(id)); err != nil {
				t.Fatalf("Deliver %s: %v", id, err)
			}
		}
	}

	deliver("1", "2", "3", "4", "5")
	for deadline := time.Now().Add(30 * time.Second); len(r.received()) < 10; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("posts = %v, want each of the five twice", r.received())
		}
	}
	r.mu.Lock()
	r.always = nil
	r.mu.Unlock()
	deliver("6", "7", "8")

	// 6 is what finds the receiver back
	assertPosts(t, waitFor(t, st, r, 18)[10:], "6", "1", "2", "3", "4", "5", "7", "8")
}

// Batches the receiver never takes, each due again as soon as it failed, hold up no other:
// neither one that has not been posted yet nor one that failed once. Catches a few of them
// that take turns at the lane, as three that time out do, until the window drops the rest.
func TestBatchesNeverTakenLetTheOthersThrough(t *testing.T) {
	o, st := testOutbox(t)
	DELIVERY_BACKOFF = []time.Duration{0}
	r := newScriptedReceiver(t, http.StatusServiceUnavailable) // the first of the others, once
	r.always = map[string]int{"never1": 546, "never2": 546, "never3": 546}
	session := sessionFor(o, r)

	for _, id := range []string{"never1", "never2", "never3", "once", "b", "c", "d"} {
		if err := o.Deliver(session, batchOf(id)); err != nil {
			t.Fatalf("Deliver %s: %v", id, err)
		}
	}

	owed := 7
	for deadline := time.Now().Add(5 * time.Second); owed > 3 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if err := st.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed); err != nil {
			t.Fatal(err)
		}
	}
	if owed != 3 {
		t.Errorf("%d batches are owed still, want the 3 the receiver never takes", owed)
	}
}

// However many batches are never taken, once each has failed a new one waits for one of
// their posts at most, and not for one of each: they are back in their place every time
// another is taken, and after a post that failed one that never did goes first. Catches
// messages hours late behind dozens of batches that time out, each for its 30 seconds.
func TestANewBatchWaitsForOneOfThoseNeverTakenAtMost(t *testing.T) {
	o, st := testOutbox(t)
	DELIVERY_BACKOFF = []time.Duration{time.Hour}
	r := newScriptedReceiver(t)
	r.always = map[string]int{"n1": 546, "n2": 546, "n3": 546, "n4": 546, "n5": 546}
	session := sessionFor(o, r)
	o.Close() // it keeps what follows, and the next one posts it
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5", "a", "b", "c", "d"} {
		if err := o.Deliver(session, batchOf(id)); err != nil {
			t.Fatalf("Deliver %s: %v", id, err)
		}
	}

	next := NewOutbox(st.DB, o.openbsp, waLog.Noop)
	t.Cleanup(next.Close)
	if err := next.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	want := []string{"n1", "n2", "n3", "n4", "n5", "a", "n2", "b", "n3", "c", "n4", "d", "n5"}
	for deadline := time.Now().Add(5 * time.Second); len(r.received()) < len(want) && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	assertPosts(t, r.received(), want...)
}

// A refusal is the receiver's last word on that batch: it is dropped, and the lane
// moves on to the next one instead of asking again.
func TestOutboxDropsWhatTheReceiverRefuses(t *testing.T) {
	o, st := testOutbox(t)
	r := newScriptedReceiver(t, http.StatusPaymentRequired)
	session := sessionFor(o, r)

	_ = o.Deliver(session, batchOf("capped"))
	_ = o.Deliver(session, batchOf("next"))

	assertPosts(t, waitFor(t, st, r, 2), "capped", "next")
}

// A 500 is retried while it may be a blip, without holding the batches behind it; one
// that outlasts FAULT_WINDOW is a batch the receiver will never take, and is dropped.
func TestOutboxGivesUpOnAPersistentFault(t *testing.T) {
	o, st := testOutbox(t)
	FAULT_WINDOW = 20 * time.Millisecond
	DELIVERY_BACKOFF = []time.Duration{10 * time.Millisecond}
	r := newScriptedReceiver(t)
	r.always = map[string]int{"poison": http.StatusInternalServerError}
	session := sessionFor(o, r)

	_ = o.Deliver(session, batchOf("poison"))
	_ = o.Deliver(session, batchOf("next"))

	got := waitFor(t, st, r, 3)
	if got[0] != "poison" || got[1] != "next" {
		t.Fatalf("posts = %v, want next posted right after poison first failed", got)
	}
	for _, id := range got[2:] {
		if id != "poison" {
			t.Fatalf("posts = %v, want only poison retries after next", got)
		}
	}
}

// What WhatsApp kept over a long outage goes in batches a receiver gets through, in the
// order a batch is read, and one it never takes costs what it carries and nothing else.
// Catches the whole queue in one batch: too much for the time a post has, it failed
// each time it was posted, and five minutes of 500 lost all the outage.
func TestALongQueueIsSeveralBatches(t *testing.T) {
	lines, fault, backoff := BATCH_LINES, FAULT_WINDOW, DELIVERY_BACKOFF
	t.Cleanup(func() { BATCH_LINES, FAULT_WINDOW, DELIVERY_BACKOFF = lines, fault, backoff })
	BATCH_LINES, FAULT_WINDOW, DELIVERY_BACKOFF = 5, 20*time.Millisecond, []time.Duration{5 * time.Millisecond}

	m, session := pullHarness(t)
	var (
		mu    sync.Mutex
		taken []string
	)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch WebhookBatch
		_ = json.NewDecoder(r.Body).Decode(&batch)
		if batch.lines() > 5 || batch.Session == "" || batch.OrganizationAddress != session.Address {
			t.Errorf("posted %d lines of %q, session %q", batch.lines(), batch.OrganizationAddress, batch.Session)
		}
		var said []string
		for _, contact := range batch.Contacts {
			said = append(said, "name "+contact.Address)
		}
		for _, message := range batch.Messages {
			if message.ExternalID == "m7" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			said = append(said, message.ExternalID)
		}
		for _, status := range batch.Statuses {
			said = append(said, "read "+status.ExternalID)
		}
		mu.Lock()
		taken = append(taken, said...)
		mu.Unlock()
	}))
	t.Cleanup(receiver.Close)
	session.deliverBy(contract1(m.openbsp, receiver.URL))

	session.beginDrain()
	want := []string{"name ana"}
	for i := range 12 {
		id := fmt.Sprintf("m%d", i)
		batch := batchOf(id)
		if i == 0 {
			batch.Contacts = []WebhookContact{{Address: "ana"}}
		}
		if err := m.deliver(session, batch); err != nil {
			t.Fatal(err)
		}
		if err := m.deliver(session, WebhookBatch{OrganizationAddress: session.Address, Statuses: []WebhookStatus{{ExternalID: id}}}); err != nil {
			t.Fatal(err)
		}
		want = append(want, id)
	}
	for i := range 12 {
		want = append(want, fmt.Sprintf("read m%d", i))
	}
	if err := m.flushOffline(session); err != nil {
		t.Fatal(err)
	}

	owed := 1
	for deadline := time.Now().Add(5 * time.Second); owed > 0 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if err := m.store.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	var lost []string
	at := 0
	for _, line := range want {
		if at < len(taken) && taken[at] == line {
			at++
			continue
		}
		lost = append(lost, line)
	}
	if owed != 0 || at != len(taken) || len(lost) == 0 || len(lost) > 5 || !slices.Contains(lost, "m7") {
		t.Errorf("the receiver took %v and is owed %d; lost %v, want the one batch of m7 and the rest in order", taken, owed, lost)
	}
}

// A batch is bounded in bytes too, whoever reads it, and a line larger than that by
// itself goes alone. Catches a halving that never ends, or that drops a line.
func TestABatchOfLongMessagesIsSeveral(t *testing.T) {
	most := BATCH_BYTES
	t.Cleanup(func() { BATCH_BYTES = most })
	BATCH_BYTES = 10_000

	m, session := pullHarness(t)
	whole := WebhookBatch{OrganizationAddress: session.Address, History: true, Request: "r1"}
	for i, size := range []int{3000, 3000, 3000, 3000, 30_000, 3000, 10} {
		whole.Messages = append(whole.Messages, WebhookMessage{ExternalID: fmt.Sprint(i),
			Content: MessageContent{Version: "1", Type: "text", Text: strings.Repeat("a", size)}})
	}
	if err := m.outbox.Deliver(session, whole); err != nil {
		t.Fatal(err)
	}
	var ids []string
	items := readStream(t, m.stream, session.key().String(), "", 0)
	for _, item := range items {
		var batch WebhookBatch
		if err := json.Unmarshal(item.Body, &batch); err != nil || !batch.History || batch.Request != "r1" {
			t.Errorf("a batch lost what it is of: %.120s (%v)", item.Body, err)
		}
		if len(item.Body) > 10_000 && len(batch.Messages) > 1 {
			t.Errorf("%d messages in a batch of %d bytes", len(batch.Messages), len(item.Body))
		}
		for _, message := range batch.Messages {
			ids = append(ids, message.ExternalID)
		}
	}
	if got := strings.Join(ids, ""); got != "0123456" || len(items) == len(ids) {
		t.Errorf("%d batches carry %q, want all seven in order, the short ones together", len(items), got)
	}
}

// What one process queued and could not post, the next one posts on Start.
func TestOutboxResumesAfterRestart(t *testing.T) {
	o, st := testOutbox(t)
	r := newScriptedReceiver(t)
	session := sessionFor(o, r)

	payload, _ := json.Marshal(batchOf("left-behind"))
	if _, err := st.DB.Exec(`
		insert into bridge_outbox (address, webhook_url, payload, queued_at)
		values ($1, $2, $3, $4)`,
		session.Address, r.server.URL, string(payload), time.Now().UnixMilli(),
	); err != nil {
		t.Fatalf("seed outbox: %v", err)
	}

	restarted := NewOutbox(st.DB, o.openbsp, waLog.Noop)
	t.Cleanup(restarted.Close)
	if err := restarted.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	assertPosts(t, waitFor(t, st, r, 1), "left-behind")
}

// A lane retrying a batch its receiver cannot take stops when its outbox closes,
// and the batch stays owed, as does one delivered after. A lane that never stopped
// outlived the test that started it, retrying against a closed store and receiver
// and reading DELIVERY_BACKOFF and DELIVERY_WINDOW while later tests set them,
// which -race reported as a data race.
func TestAClosedOutboxStopsItsLanes(t *testing.T) {
	o, st := testOutbox(t)
	r := newScriptedReceiver(t)
	r.always = map[string]int{"held": http.StatusServiceUnavailable}
	session := sessionFor(o, r)
	_ = o.Deliver(session, batchOf("held"))
	for deadline := time.Now().Add(5 * time.Second); len(r.received()) < 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the lane never retried: %v", r.received())
		}
	}

	closed := make(chan struct{})
	go func() {
		o.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return: a lane is still running")
	}

	_ = o.Deliver(session, batchOf("after"))
	var owed int
	if err := st.DB.QueryRow(`select count(*) from bridge_outbox`).Scan(&owed); err != nil || owed != 2 {
		t.Errorf("after Close the outbox owes %d batch(es) (%v), want the held one and the one delivered after", owed, err)
	}
}

func TestDeliveryVerdict(t *testing.T) {
	cases := []struct {
		err  error
		want verdict
	}{
		{nil, delivered},
		{errors.New("dial tcp: connection refused"), unreachable},
		{context.DeadlineExceeded, unreachable},
		{&ResponseError{Status: http.StatusRequestTimeout}, unreachable},
		{&ResponseError{Status: http.StatusTooManyRequests}, unreachable},
		{&ResponseError{Status: http.StatusBadGateway}, unreachable},
		{&ResponseError{Status: http.StatusServiceUnavailable}, unreachable},
		{&ResponseError{Status: http.StatusGatewayTimeout}, unreachable},
		{&ResponseError{Status: 546}, unreachable}, // a Supabase function past its CPU
		{&ResponseError{Status: http.StatusNotImplemented}, unreachable},
		{&ResponseError{Status: http.StatusInternalServerError}, faulted},
		{&ResponseError{Status: http.StatusBadRequest}, refused},
		{&ResponseError{Status: http.StatusUnauthorized}, refused},
		{&ResponseError{Status: http.StatusPaymentRequired}, refused},
	}
	for _, c := range cases {
		if got := deliveryVerdict(c.err); got != c.want {
			t.Errorf("%v: got %d, want %d", c.err, got, c.want)
		}
	}
}
