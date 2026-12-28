package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// postedTo is a consumer the bridge posts streams to: it keeps each post's body and
// headers, and answers what answer says, 200 when it is nil.
type postedTo struct {
	mu     sync.Mutex
	bodies [][]byte
	heads  []http.Header
	paths  []string
	answer func(n int, w http.ResponseWriter, r *http.Request)
	server *httptest.Server
}

func newPostedTo(t *testing.T, answer func(n int, w http.ResponseWriter, r *http.Request)) *postedTo {
	t.Helper()
	p := &postedTo{answer: answer}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		p.mu.Lock()
		p.bodies, p.heads, p.paths = append(p.bodies, body), append(p.heads, r.Header.Clone()), append(p.paths, r.URL.String())
		n := len(p.bodies)
		p.mu.Unlock()
		if p.answer != nil {
			p.answer(n, w, r)
		}
	}))
	t.Cleanup(p.server.Close)
	return p
}

// at is a stream posted to p, with the most items a post has by default.
func (p *postedTo) at() posting { return posting{url: p.server.URL, limit: STREAM_LIMIT} }

// said is what each post carried, an item by its message's id or its word.
func (p *postedTo) said(t *testing.T) (posts [][]string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, body := range p.bodies {
		var answer pullAnswer
		if err := json.Unmarshal(body, &answer); err != nil {
			t.Fatalf("a post is no answer of a pull: %v: %s", err, body)
		}
		posts = append(posts, saidIn(t, answer.Items))
	}
	return posts
}

func saidIn(t *testing.T, items []StreamItem) []string {
	t.Helper()
	said := []string{}
	for _, item := range items {
		if item.Type == itemEvent {
			var word SessionEvent
			_ = json.Unmarshal(item.Body, &word)
			said = append(said, word.Event)
			continue
		}
		var batch WebhookBatch
		_ = json.Unmarshal(item.Body, &batch)
		for _, message := range batch.Messages {
			said = append(said, message.ExternalID)
		}
	}
	return said
}

// waits for the posts to say want, one entry a post.
func (p *postedTo) waits(t *testing.T, want ...[]string) {
	t.Helper()
	var got [][]string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if got = p.said(t); reflect.DeepEqual(got, want) {
			return
		}
		if len(got) > len(want) {
			break
		}
	}
	t.Fatalf("the consumer was posted %v, want %v", got, want)
}

// owesNothing waits for the stream of key to be acknowledged to its end.
func owesNothing(t *testing.T, m *Manager, key string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if holds, err := m.stream.Holds(context.Background(), key); err != nil {
			t.Fatal(err)
		} else if !holds {
			return
		}
	}
	t.Fatalf("the stream of %s is owed still", key)
}

// pushHarness is a manager with one session, whose stream is posted once a test says
// where (pushTo).
func pushHarness(t *testing.T) (*Manager, *Session) {
	t.Helper()
	backoff := DELIVERY_BACKOFF
	DELIVERY_BACKOFF = []time.Duration{time.Millisecond}
	t.Cleanup(func() { DELIVERY_BACKOFF = backoff })
	m, session := pullHarness(t)
	t.Cleanup(m.stopPushes)
	return m, session
}

// A stream is the same whoever starts the conversation: what is posted is byte for
// byte what a pull of the same stream answers, to the one address the pairing named,
// with the bridge's bearer and its contract, and a 2xx acknowledges it, the media it
// names too, which were there to fetch until then.
func TestAPushPostsWhatAPullAnswers(t *testing.T) {
	m, session := pushHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	key := session.key().String()

	uri, err := session.delivery().receiver.UploadMedia(session, "foto.jpg", "image/jpeg", []byte("jpeg"))
	if err != nil {
		t.Fatal(err)
	}
	batch := batchOf("photo <&>")
	batch.Messages[0].Content = MessageContent{Version: "1", Type: "file", Kind: "image",
		File: &FilePayload{MimeType: "image/jpeg", URI: uri}}
	if err := m.outbox.Deliver(session, batch); err != nil {
		t.Fatal(err)
	}
	m.postSessionEvent(session, "disconnected", nil)
	_, pulled := contractCall(t, server, http.MethodPost, "/sessions/"+key+"/pull", "2", `{}`)

	medium := make(chan string, 1)
	consumer := newPostedTo(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		_, data := contractCall(t, server, http.MethodGet, "/sessions/"+key+"/"+uri, "2", "")
		medium <- string(data)
		w.WriteHeader(http.StatusAccepted)
	})
	m.pushTo(key, posting{url: consumer.server.URL + "/hook?tenant=7", limit: STREAM_LIMIT})
	owesNothing(t, m, key)

	if len(consumer.bodies) != 1 || string(consumer.bodies[0])+"\n" != string(pulled) {
		t.Errorf("posted  %s\npulled  %s", consumer.bodies, pulled)
	}
	if got := consumer.paths[0]; got != "/hook?tenant=7" {
		t.Errorf("posted to %s, want the address as the pairing wrote it", got)
	}
	head := consumer.heads[0]
	if head.Get("Authorization") != "Bearer t" || head.Get(contractHeader) != contractServed ||
		head.Get("Content-Type") != "application/json" {
		t.Errorf("posted with %v", head)
	}
	if got := <-medium; got != "jpeg" {
		t.Errorf("the file, before the post was answered: %q", got)
	}
	if resp, _ := contractCall(t, server, http.MethodGet, "/sessions/"+key+"/"+uri, "2", ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("the file once its item was taken: %d, want 404", resp.StatusCode)
	}
	if resp, data := contractCall(t, server, http.MethodPost, "/sessions/"+key+"/pull", "2", `{}`); resp.StatusCode != http.StatusConflict {
		t.Errorf("a pull beside the posts: %d %s, want 409", resp.StatusCode, data)
	}
}

// A post is under 16 MB, whatever its items add up to, and an item that is larger goes
// alone: nothing is left behind and the order holds. Catches a post a consumer refuses
// for its size, and is posted again until the window drops all of it.
func TestAPostIsUnder16MB(t *testing.T) {
	if whole := STREAM_BYTES + 1<<16; whole > 16_000_000 { // 100 cursors, and the answer around the items
		t.Errorf("a post may be %d bytes", whole)
	}
	most := STREAM_BYTES
	t.Cleanup(func() { STREAM_BYTES = most })
	STREAM_BYTES = 15_000

	m, session := pushHarness(t)
	key := session.key().String()
	for id, thousands := range []int{6, 6, 6, 1, 17, 1, 1} {
		batch := batchOf(fmt.Sprint(id))
		batch.Messages[0].Content = MessageContent{Version: "1", Type: "text", Text: strings.Repeat("a", thousands*1000)}
		if err := m.outbox.Deliver(session, batch); err != nil {
			t.Fatal(err)
		}
	}
	consumer := newPostedTo(t, nil)
	m.pushTo(key, consumer.at())
	consumer.waits(t, []string{"0", "1"}, []string{"2", "3"}, []string{"4"}, []string{"5", "6"})
	owesNothing(t, m, key)
}

// Nothing refuses an item: whatever is no 2xx means later, and the same items are
// posted again from the oldest owed, with what came meanwhile behind them. Catches a
// 4xx dropping what it answers, in silence, and a redirect followed with the bearer.
func TestWhateverIsNo2xxIsPostedAgain(t *testing.T) {
	elsewhere := newPostedTo(t, nil)
	for _, status := range []int{302, 307, 400, 401, 404, 413, 422, 429, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			m, session := pushHarness(t)
			key := session.key().String()
			_ = m.outbox.Deliver(session, batchOf("first"))
			consumer := newPostedTo(t, func(n int, w http.ResponseWriter, _ *http.Request) {
				switch n {
				case 1:
					w.Header().Set("Location", elsewhere.server.URL)
					w.WriteHeader(status)
				case 2:
					_ = m.outbox.Deliver(session, batchOf("second"))
					w.WriteHeader(status)
				}
			})
			m.pushTo(key, consumer.at())
			consumer.waits(t, []string{"first"}, []string{"first"}, []string{"first", "second"})
			owesNothing(t, m, key)
		})
	}
	if got := elsewhere.said(t); len(got) != 0 {
		t.Errorf("a redirect was followed: %v", got)
	}
}

// A post nobody answers holds back what is behind it in its session, and nothing of
// another's. Catches a post that waits holding up every session, and one overtaken.
func TestAPostUnansweredHoldsItsOwnSessionAlone(t *testing.T) {
	m, stuck := pushHarness(t)
	release := make(chan struct{})
	hangs := newPostedTo(t, func(int, http.ResponseWriter, *http.Request) { <-release })
	other := &Session{Address: "5491100002222", OrganizationID: "org", how: delivery{receiver: m.stream}}
	m.sessions[other.key()] = other
	answers := newPostedTo(t, nil)
	m.pushTo(stuck.key().String(), hangs.at())
	m.pushTo(other.key().String(), answers.at())

	_ = m.outbox.Deliver(stuck, batchOf("one"))
	hangs.waits(t, []string{"one"})
	_ = m.outbox.Deliver(stuck, batchOf("two"))
	_ = m.outbox.Deliver(other, batchOf("theirs"))
	answers.waits(t, []string{"theirs"})
	hangs.waits(t, []string{"one"})
	close(release)
	hangs.waits(t, []string{"one"}, []string{"two"})
}

// What the window ends is said with a gap in the same stream, whoever reads it.
func TestAnItemNobodyTakesInItsWindowIsAGap(t *testing.T) {
	m, session := pushHarness(t)
	key := session.key().String()
	if err := m.store.SaveMapping(context.Background(), SessionMapping{
		DeviceJID: "x", OrganizationID: "org", Address: session.Address, Delivery: deliveryPull}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	takes := false
	consumer := newPostedTo(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !takes {
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	_ = m.outbox.Deliver(session, batchOf("old"))
	if _, err := m.store.DB.Exec(`update bridge_stream set queued_at = 1`); err != nil {
		t.Fatal(err)
	}
	m.pushTo(key, consumer.at())
	m.stream.sweep()
	mu.Lock()
	takes = true
	mu.Unlock()
	owesNothing(t, m, key)
	posts := consumer.said(t)
	if last := posts[len(posts)-1]; !reflect.DeepEqual(last, []string{"gap"}) {
		t.Errorf("the last post said %v, want the gap alone", last)
	}
}

// A bridge that stops gives up the post under way, which is owed still, and the next
// one posts it, a session it no longer holds included; what a consumer took is
// acknowledged, so it is not posted twice.
func TestWhatIsOwedIsPostedAfterARestart(t *testing.T) {
	m, session := pushHarness(t)
	key := session.key().String()
	consumer := newPostedTo(t, func(n int, _ http.ResponseWriter, r *http.Request) {
		if n == 2 {
			<-r.Context().Done()
		}
	})
	if err := savePushOn(context.Background(), m.store.DB, key, "x", consumer.at()); err != nil {
		t.Fatal(err)
	}
	if err := m.startPushes(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = m.outbox.Deliver(session, batchOf("taken"))
	consumer.waits(t, []string{"taken"})
	_ = m.outbox.Deliver(session, batchOf("cut"))
	consumer.waits(t, []string{"taken"}, []string{"cut"})
	m.stopPushes()

	next := &Manager{store: m.store, openbsp: m.openbsp, stream: NewStream(m.store.DB, waLog.Noop), log: waLog.Noop}
	t.Cleanup(next.stopPushes)
	if err := next.startPushes(context.Background()); err != nil {
		t.Fatal(err)
	}
	consumer.waits(t, []string{"taken"}, []string{"cut"}, []string{"cut"})
	owesNothing(t, m, key)
}

// An address is its pairing's: the next start posts there again and says so, and what a
// session that is gone owes goes there too. A store that went back to v0.4.1 and came
// again may hold one whose number that bridge paired again, for a consumer that pulls:
// catches the stream posted to the consumer before it, out of reach of its own.
func TestAnAddressIsItsPairings(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		for name, test := range map[string]struct {
			again    []SessionMapping // the session v0.4.1 leaves, nil for the one there was
			posted   bool
			delivery string // what the session says, "" for none
		}{
			"nothing happened": {nil, true, deliveryPush},
			"paired to pull":   {[]SessionMapping{{Delivery: deliveryPull}}, false, deliveryPull},
			"paired to push":   {[]SessionMapping{{Delivery: deliveryPush, WebhookURL: "http://127.0.0.1:1"}}, true, deliveryPush},
			"logged out":       {[]SessionMapping{}, true, ""},
		} {
			t.Run(name, func(t *testing.T) {
				ctx, path, consumer := context.Background(), newStore(), newPostedTo(t, nil)
				st := openStore(t, path)
				key := sessionKey{owner: "acme", address: ownNumber}
				if err := st.SavePairing(ctx, SessionMapping{DeviceJID: linkedDevice(t, st, ownNumber, 1).ID.String(),
					OrganizationID: key.owner, Address: key.address, Delivery: deliveryPull, Posted: consumer.at()}, "", nil); err != nil {
					t.Fatal(err)
				}
				owed, _ := json.Marshal(batchOf("owed"))
				if err := NewStream(st.DB, waLog.Noop).Append(key.String(), itemBatch, owed); err != nil {
					t.Fatal(err)
				}
				if test.again != nil {
					if _, err := st.DB.Exec(`delete from bridge_sessions`); err != nil {
						t.Fatal(err)
					}
				}
				for _, mapping := range test.again {
					mapping.DeviceJID = linkedDevice(t, st, ownNumber, 2).ID.String()
					mapping.OrganizationID, mapping.Address = key.owner, key.address
					if err := st.SaveMapping(ctx, mapping); err != nil {
						t.Fatal(err)
					}
				}
				st.DB.Close()

				m, _ := startedBridge(t, path, nil, 0)
				t.Cleanup(m.stopPushes)
				session, delivery := m.Get(key), ""
				if session != nil {
					delivery = session.status().Delivery
				}
				if delivery != test.delivery {
					t.Errorf("the session says %q, want %q", delivery, test.delivery)
				}
				if test.posted {
					consumer.waits(t, []string{"owed"})
					owesNothing(t, m, key.String())
					return
				}
				if m.pushing(key.String()) {
					t.Error("posted to the consumer of the pairing before")
				}
				if left, err := m.store.Pushes(ctx); err != nil || len(left) != 0 {
					t.Errorf("the address is still kept: %v (%v)", left, err)
				}
				if got := readStream(t, m.stream, key.String(), "", 0); len(got) != 1 {
					t.Errorf("its own consumer pulls %d item(s), want 1", len(got))
				}
			})
		}
	})
}

// A stream has one reader: the posts to an address begin once those to the one before
// are over, what that one took acknowledged. Catches an item posted to both.
func TestTheNextAddressWaitsForTheLastPost(t *testing.T) {
	m, session := pushHarness(t)
	key := session.key().String()
	_ = m.outbox.Deliver(session, batchOf("one"))
	over := make(chan struct{})
	m.pushes.lanes = map[string]*pushLane{key: {to: posting{url: "the one before"}, stop: func() {}, over: over}}

	consumer := newPostedTo(t, nil)
	m.pushTo(key, consumer.at())
	time.Sleep(50 * time.Millisecond)
	if got := consumer.said(t); len(got) != 0 {
		t.Errorf("posted %v beside the last post", got)
	}
	close(over)
	consumer.waits(t, []string{"one"})
}

// A bridge that stops posts nothing more: a pairing that completes meanwhile is posted
// by the next start. Catches a post the end of the process cuts.
func TestNothingIsPostedOnceTheBridgeStops(t *testing.T) {
	m, session := pushHarness(t)
	key := session.key().String()
	_ = m.outbox.Deliver(session, batchOf("one"))
	consumer := newPostedTo(t, nil)
	m.stopPushes()
	m.pushTo(key, consumer.at())
	if m.pushing(key) {
		t.Error("posts begin once the bridge stopped")
	}
}

// Forgetting an address and pairing the number again are one after the other. Catches
// the address a pairing has just written forgotten as the one before's, and its stream
// posted to nobody.
func TestAPairingsAddressIsNotForgottenAsTheLastOnes(t *testing.T) {
	ctx := context.Background()
	m, session := pushHarness(t)
	key := session.key().String()
	nobody := posting{url: "http://127.0.0.1:1", limit: STREAM_LIMIT}
	if err := savePushOn(ctx, m.store.DB, key, "x", nobody); err != nil {
		t.Fatal(err)
	}
	paired := m.turn(session.key()) // a pairing is completing
	ended := make(chan bool, 1)
	go func() {
		over, err := m.endPush(ctx, key)
		if err != nil {
			t.Error(err)
		}
		ended <- over
	}()
	time.Sleep(50 * time.Millisecond) // endPush is there by now
	if err := m.store.SavePairing(ctx, SessionMapping{DeviceJID: "y", OrganizationID: "org", Address: session.Address,
		Delivery: deliveryPull, Posted: nobody}, "", nil); err != nil {
		t.Fatal(err)
	}
	paired()
	if <-ended {
		t.Error("the new pairing's address is forgotten")
	}
}

// What a reader got through is acknowledged though it is gone by the time it says so:
// a bridge stopped as a post is taken does not post it again.
func TestAReaderThatIsGoneAcknowledgesAllTheSame(t *testing.T) {
	m, session := pullHarness(t)
	key := session.key().String()
	_ = m.outbox.Deliver(session, batchOf("taken"))
	items := readStream(t, m.stream, key, "", 0)
	gone, leave := context.WithCancel(context.Background())
	leave()
	_, _ = m.pulled(gone, key, items[0].Cursor, STREAM_LIMIT, 0)
	if left := readStream(t, m.stream, key, "", 0); len(left) != 0 {
		t.Errorf("still owed: %s", left[0].Body)
	}
}

// Where a stream is posted is kept while something may still come of it: a session of
// its number that streams, or an item it owes. Then it is forgotten, and the session
// is unknown rather than one that pushes.
func TestAStreamPostedToItsEndIsForgotten(t *testing.T) {
	ctx := context.Background()
	m, session := pushHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	key := session.key().String()
	consumer := newPostedTo(t, func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	mapping := SessionMapping{DeviceJID: "x", OrganizationID: "org", Address: session.Address, Delivery: deliveryPull, Posted: consumer.at()}
	if err := m.store.SavePairing(ctx, mapping, "", nil); err != nil {
		t.Fatal(err)
	}
	m.pushTo(key, mapping.Posted)
	pull := func() int {
		t.Helper()
		resp, _ := contractCall(t, server, http.MethodPost, "/sessions/"+key+"/pull", "2", `{"wait": 0}`)
		return resp.StatusCode
	}

	if ended, err := m.endPush(ctx, key); ended || err != nil {
		t.Fatalf("forgotten while its session streams: %v", err)
	}
	_ = m.outbox.Deliver(session, batchOf("last"))
	if err := m.forget(ctx, session); err != nil {
		t.Fatal(err)
	}
	if _, err := m.store.DB.Exec(`delete from bridge_sessions`); err != nil {
		t.Fatal(err)
	}
	if ended, err := m.endPush(ctx, key); ended || err != nil {
		t.Fatalf("forgotten while it owes an item: %v", err)
	}
	if got := pull(); got != http.StatusConflict {
		t.Errorf("a pull beside the posts of a session that is gone: %d, want 409", got)
	}
	if _, err := m.store.DB.Exec(`delete from bridge_stream`); err != nil {
		t.Fatal(err)
	}
	if ended, err := m.endPush(ctx, key); !ended || err != nil {
		t.Fatalf("not forgotten with nothing owed and no session: %v", err)
	}
	if left, err := m.store.Pushes(ctx); err != nil || len(left) != 0 {
		t.Errorf("still kept: %v (%v)", left, err)
	}
	if got := pull(); got != http.StatusNotFound {
		t.Errorf("a pull once it owes nothing: %d, want 404", got)
	}
}

// Paired with the push of contract 2, a number's stream is posted from its first word
// on; paired again, what the stream owes goes where the new pairing says, and its
// consumer hears no logged_out, since the stream it reads goes on. Catches a pairing
// that leaves what is owed at the old address, and one a restart forgets.
func TestAPairingSaysWhereItsStreamIsPosted(t *testing.T) {
	eachEngine(t, testWhereAStreamIsPosted)
}

func testWhereAStreamIsPosted(t *testing.T, newStore func() string) {
	backoff := DELIVERY_BACKOFF
	DELIVERY_BACKOFF = []time.Duration{time.Millisecond}
	t.Cleanup(func() { DELIVERY_BACKOFF = backoff })
	m, server := compatServer(t, openStore(t, newStore()), &Config{})
	t.Cleanup(m.stopPushes)
	key := sessionKey{owner: "acme", address: "5491100000100"}
	pair := func(body string) *Session {
		t.Helper()
		resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2", body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("pairing: %d %s", resp.StatusCode, data)
		}
		pairNow(t, m, data, key.address)
		return m.Get(key)
	}
	state := func() string {
		t.Helper()
		var status SessionStatus
		_, data := contractCall(t, server, http.MethodGet, "/sessions/"+key.String(), "2", "")
		_ = json.Unmarshal(data, &status)
		return status.Delivery
	}

	refuses := newPostedTo(t, func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	session := pair(`{"owner": "acme", "webhook_url": "` + refuses.server.URL + `/in"}`)
	if state() != deliveryPush {
		t.Error("a session that pushes says it pulls")
	}
	if err := m.outbox.Deliver(session, batchOf("owed")); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); len(refuses.said(t)) < 2 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	if got := refuses.said(t); len(got) < 2 || got[0][0] != "connected" {
		t.Fatalf("the first address was posted %v", got)
	}

	takes := newPostedTo(t, nil)
	pair(`{"owner": "acme", "delivery": "push", "webhook_url": "` + takes.server.URL + `/in"}`)
	owesNothing(t, m, key.String())
	var heard []string
	for _, post := range takes.said(t) {
		heard = append(heard, post...)
	}
	if want := []string{"connected", "owed", "connected"}; !reflect.DeepEqual(heard, want) {
		t.Errorf("the second address heard %v, want %v", heard, want)
	}
	if left, err := m.store.Pushes(context.Background()); err != nil || left[key.String()] != (posting{takes.server.URL + "/in", STREAM_LIMIT}) {
		t.Errorf("kept for the next start: %v (%v)", left, err)
	}

	pair(`{"owner": "acme", "delivery": "pull"}`)
	if state() != deliveryPull {
		t.Error("a session that pulls says it pushes")
	}
	if got := wordsOf(t, m.stream, key.String()); !reflect.DeepEqual(got, []string{"connected/acme"}) {
		t.Errorf("pulled after a push: %v", got)
	}
	if left, err := m.store.Pushes(context.Background()); err != nil || len(left) != 0 {
		t.Errorf("posted still: %v (%v)", left, err)
	}

	session = pair(`{"owner": "acme", "webhook_url": "` + takes.server.URL + `/in"}`)
	owesNothing(t, m, key.String())
	if ended, err := m.endPush(context.Background(), key.String()); ended || err != nil {
		t.Errorf("forgotten with its session paired (%v)", err)
	}
	if err := m.forget(context.Background(), session); err != nil {
		t.Fatal(err)
	}
	if ended, err := m.endPush(context.Background(), key.String()); !ended || err != nil {
		t.Errorf("kept with its session gone and nothing owed (%v)", err)
	}
}

// restartable is a bridge on a store of its own with ownNumber's device linked, to be
// started again on what it kept. It dials nobody.
type restartable struct {
	*Manager
	server *httptest.Server
	at     atomic.Int64 // its clock
	again  func()
}

func newRestartable(t *testing.T, path string) *restartable {
	t.Helper()
	b := &restartable{}
	backoff := DELIVERY_BACKOFF
	DELIVERY_BACKOFF = []time.Duration{time.Millisecond}
	t.Cleanup(func() { DELIVERY_BACKOFF = backoff })
	start := func() {
		b.Manager, b.server = compatServer(t, openStore(t, path), &Config{})
		b.connect, b.jitter = func(*Session) error { return nil }, func() time.Duration { return 0 }
		b.clock = func() time.Time { return time.UnixMilli(b.at.Load()) }
	}
	b.again = func() {
		b.server.Close()
		b.Stop()
		b.store.DB.Close()
		start()
		if err := b.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	start()
	t.Cleanup(func() { b.stopPushes() })
	linkedDevice(t, b.store, ownNumber, 3)
	return b
}

// pair pairs ownNumber as acme's, and answers its session.
func (b *restartable) pair(t *testing.T, contract, body string) *Session {
	t.Helper()
	resp, data := contractCall(t, b.server, http.MethodPost, "/sessions", contract, body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s", body, resp.StatusCode, data)
	}
	pairNow(t, b.Manager, data, ownNumber)
	return b.Get(sessionKey{owner: "acme", address: ownNumber})
}

// A session says when it was paired, and nothing but another pairing moves it, so that a
// consumer tells the one it left behind from the one the phone has just paired: both have
// one name. One from before the bridge noted it says null, and not when the bridge was
// upgraded. Catches a phone logged out in place of the one before it.
func TestASessionSaysWhenItWasPaired(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		b := newRestartable(t, newStore())
		path := "/sessions/" + ownNumber + "@acme"
		says := func(what string, want any) {
			t.Helper()
			var one map[string]any
			_, data := contractCall(t, b.server, http.MethodGet, path, "2", "")
			_ = json.Unmarshal(data, &one)
			var all struct{ Sessions []map[string]any }
			_, data = contractCall(t, b.server, http.MethodGet, "/sessions", "2", "")
			_ = json.Unmarshal(data, &all)
			if len(all.Sessions) != 1 || !reflect.DeepEqual(all.Sessions[0], one) {
				t.Fatalf("%s: the list says %v, and the session %v", what, all.Sessions, one)
			}
			if got, there := one["paired_at"]; !there || got != want {
				t.Errorf("%s says it was paired at %v, not %v", what, got, want)
			}
		}
		at := func(raw string) string {
			when, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				t.Fatal(err)
			}
			b.at.Store(when.UnixMilli())
			return raw
		}

		first := at("2026-12-17T10:00:00.482Z")
		b.pair(t, "2", `{"owner": "acme", "delivery": "pull"}`)
		says("a session just paired", first)
		at("2026-12-17T11:00:00.000Z")
		contractCall(t, b.server, http.MethodPatch, path, "2", `{"window_hours": 72, "delivery": "push", "webhook_url": "http://127.0.0.1:1/in", "limit": 7}`)
		says("one delivered another way", first)
		b.again()
		says("one after a restart", first)

		again := at("2026-12-17T12:00:00.000Z")
		b.pair(t, "2", `{"owner": "acme", "webhook_url": "http://127.0.0.1:1/in", "limit": 7}`)
		b.again()
		says("one paired again", again)
		old := at("2026-12-17T13:00:00.007Z")
		b.pair(t, "", `{"organization_id": "acme", "webhook_url": "http://127.0.0.1:1"}`)
		says("one paired under contract 1", old)

		b.pair(t, "2", `{"owner": "acme", "webhook_url": "http://127.0.0.1:1/in", "limit": 7}`)
		for _, column := range []string{"bridge_sessions drop column paired_at", "bridge_pushes drop column items"} {
			if _, err := b.store.DB.Exec(`alter table ` + column); err != nil { // v0.5.0's store
				t.Fatal(err)
			}
		}
		b.again()
		says("one of v0.5.0's", nil)
		if got := b.Get(sessionKey{owner: "acme", address: ownNumber}).status(); got.Limit != STREAM_LIMIT || got.WebhookURL == "" {
			t.Errorf("and it is posted as %+v", got)
		}
	})
}

// patched is what a PATCH of the session answers: its status, and its delivery, its
// address, its limit and its window.
func (b *restartable) patched(t *testing.T, body string) string {
	t.Helper()
	resp, data := contractCall(t, b.server, http.MethodPatch, "/sessions/"+ownNumber+"@acme", "2", body)
	var status SessionStatus
	if resp.StatusCode == http.StatusOK {
		_ = json.Unmarshal(data, &status)
	}
	return fmt.Sprintf("%d %s %s %d %d", resp.StatusCode, status.Delivery, status.WebhookURL, status.Limit, status.WindowHours)
}

// A session that is paired already is delivered another way when its consumer says so, with
// nothing scanned: posted to another address, so many items a post, or pulled. What it owes
// goes that way too, what the call leaves out stays, one that cannot be changes nothing, and
// nothing is said in the stream. Catches items left to an address nobody is at any more, a
// consumer told that its number was logged out, and a post too large for it.
func TestASessionIsDeliveredAnotherWay(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		b := newRestartable(t, newStore())
		session := b.pair(t, "2", `{"owner": "acme", "delivery": "pull"}`)
		key := session.key().String()
		if _, err := b.pulled(context.Background(), key, readStream(t, b.stream, key, "", 0)[0].Cursor, 1, 0); err != nil {
			t.Fatal(err) // its connected is read
		}
		says := func(body, want string) {
			t.Helper()
			if got := b.patched(t, body); got != want {
				t.Errorf("%s answers %q, not %q", body, got, want)
			}
		}
		refuses := newPostedTo(t, func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
		takes := newPostedTo(t, nil)
		for _, id := range []string{"1", "2", "3"} {
			_ = b.outbox.Deliver(session, batchOf(id))
		}

		says(`{"window_hours": 72}`, "200 pull  0 72")
		for _, body := range []string{`{"webhook_url": "https://c.example"}`, `{"limit": 1}`, `{"delivery": "push"}`, `{"delivery": "push", "webhook_url": "/in"}`} {
			says(body, "400   0 0")
		}
		says(`{"delivery": "push", "webhook_url": "`+refuses.server.URL+`", "limit": 1}`, "200 push "+refuses.server.URL+" 1 72")
		for deadline := time.Now().Add(5 * time.Second); len(refuses.said(t)) == 0 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		}
		if got := refuses.said(t); len(got) == 0 || !reflect.DeepEqual(got[0], []string{"1"}) {
			t.Fatalf("one item a post: %v", got)
		}
		says(`{"webhook_url": "`+takes.server.URL+`"}`, "200 push "+takes.server.URL+" 1 72")
		owesNothing(t, b.Manager, key)
		takes.waits(t, []string{"1"}, []string{"2"}, []string{"3"})
		if resp, _ := contractCall(t, b.server, http.MethodPost, "/sessions/"+key+"/pull", "2", `{"wait": 0}`); resp.StatusCode != http.StatusConflict {
			t.Errorf("a pull beside the posts: %d", resp.StatusCode)
		}

		for body, want := range map[string]string{
			`{"delivery": "pull", "limit": 3}`:                         "400   0 0",
			`{"delivery": "pull", "webhook_url": "https://c.example"}`: "400   0 0",
			`{"delivery": "post"}`:                                     "400   0 0",
			`{"webhook_url": "ftp://c.example", "limit": 3}`:           "400   0 0",
			`{"limit": 3, "window_hours": 1000}`:                       "422   0 0",
		} {
			says(body, want)
		}
		says(`{}`, "200 push "+takes.server.URL+" 1 72")
		says(`{"limit": 500}`, "200 push "+takes.server.URL+" 100 72")
		says(`{"limit": 0}`, "200 push "+takes.server.URL+" 20 72")
		says(`{"limit": 2}`, "200 push "+takes.server.URL+" 2 72")
		b.again()
		session = b.Get(session.key())
		says(`{}`, "200 push "+takes.server.URL+" 2 72")
		b.pushTo(key, posting{}) // nothing is posted while the three land
		for _, id := range []string{"4", "5", "6"} {
			_ = b.outbox.Deliver(session, batchOf(id))
		}
		if err := b.startPushes(context.Background()); err != nil {
			t.Fatal(err)
		}
		takes.waits(t, []string{"1"}, []string{"2"}, []string{"3"}, []string{"4", "5"}, []string{"6"})
		owesNothing(t, b.Manager, key)

		says(`{"delivery": "pull"}`, "200 pull  0 72")
		_ = b.outbox.Deliver(session, batchOf("7"))
		if got := saidIn(t, readStream(t, b.stream, key, "", 0)); !reflect.DeepEqual(got, []string{"7"}) || len(takes.said(t)) != 5 {
			t.Errorf("pulled after its posts: %v, with %d posts", got, len(takes.said(t)))
		}
	})
}

// A number paired under contract 1 goes to the stream when its consumer says where, with
// nothing scanned. What it was owed goes to the address it had, whole: what is held of
// WhatsApp's queue, and the message whose file is on its way there, for which the change
// waits. What comes after goes to the new one, and neither hears that the number came or
// went. A change of its window alone leaves it where it is. Catches messages lost between
// the two, a file named to a consumer that does not have it, and a number the old consumer
// drops.
func TestASessionOfContract1GoesToTheStream(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		var (
			mu    sync.Mutex
			there bool
			heard []string
		)
		old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case strings.HasSuffix(r.URL.Path, "/media"):
				_, _ = w.Write([]byte(`{"uri": "internal://media/1"}`))
				return
			case strings.HasSuffix(r.URL.Path, "/events"):
				var word SessionEvent
				_ = json.NewDecoder(r.Body).Decode(&word)
				heard = append(heard, word.Event)
				return
			case !there:
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			var batch WebhookBatch
			_ = json.NewDecoder(r.Body).Decode(&batch)
			for _, message := range batch.Messages {
				said := message.ExternalID[strings.LastIndex(message.ExternalID, ".")+1:]
				if message.Content.File != nil {
					said += " " + message.Content.File.URI
				}
				heard = append(heard, said)
			}
		}))
		defer old.Close()
		hears := func() []string { // in no order: a batch may pass one that was refused
			mu.Lock()
			defer mu.Unlock()
			return slices.Sorted(slices.Values(heard))
		}

		b := newRestartable(t, newStore())
		key := b.pair(t, "", `{"organization_id": "acme", "webhook_url": "`+old.URL+`", "limit": 9}`).key()
		b.again() // on the device that is linked
		session := b.Get(key)
		for _, asked := range []struct{ body, want string }{
			{`{}`, "200 push  0 12"},
			{`{"window_hours": 48}`, "200 push  0 48"},
			{`{"limit": 3}`, "400   0 0"},
			{`{"delivery": "push"}`, "400   0 0"},
		} {
			if got := b.patched(t, asked.body); got != asked.want {
				t.Errorf("under contract 1, %s answers %q, not %q", asked.body, got, asked.want)
			}
		}

		if err := b.deliver(session, batchOf("owed")); err != nil {
			t.Fatal(err)
		}
		session.beginDrain()
		if err := b.deliver(session, batchOf("held")); err != nil {
			t.Fatal(err)
		}
		started, arrives := make(chan struct{}), make(chan struct{})
		b.wire = func(*Session) waWire {
			return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
				close(started)
				<-arrives
				return []byte("%PDF"), nil
			}}
		}
		var both sync.WaitGroup
		both.Go(func() {
			if !b.handleEvent(session, documentFrom("file", 4)) {
				t.Error("the message with the file is not written")
			}
		})
		<-started
		takes := newPostedTo(t, nil)
		moved := make(chan string, 1)
		both.Go(func() { moved <- b.patched(t, `{"webhook_url": "`+takes.server.URL+`", "limit": 3}`) })
		select {
		case got := <-moved:
			t.Errorf("moved while a file goes to the old address: %s", got)
			moved <- got
		case <-time.After(100 * time.Millisecond):
		}
		close(arrives)
		both.Wait()
		if got, want := <-moved, "200 push "+takes.server.URL+" 3 48"; got != want {
			t.Errorf("moved, it answers %q, not %q", got, want)
		}

		if err := b.deliver(session, batchOf("next")); err != nil {
			t.Fatal(err)
		}
		if posts := takes.said(t); len(posts) != 0 {
			t.Errorf("posted before WhatsApp's queue ended: %v", posts)
		}
		if err := b.flushOffline(session); err != nil {
			t.Fatal(err)
		}
		takes.waits(t, []string{"next"})
		mu.Lock()
		there = true
		mu.Unlock()
		want := []string{"connected", "file internal://media/1", "held", "owed"}
		for deadline := time.Now().Add(5 * time.Second); len(hears()) < len(want) && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		}
		if got := hears(); !reflect.DeepEqual(got, want) {
			t.Errorf("the old address hears %v, not %v", got, want)
		}

		b.again()
		if got, want := b.patched(t, `{}`), "200 push "+takes.server.URL+" 3 48"; got != want {
			t.Errorf("after a restart it answers %q, not %q", got, want)
		}
		if err := b.deliver(b.Get(key), batchOf("later")); err != nil {
			t.Fatal(err)
		}
		owesNothing(t, b.Manager, key.String())
		// the post that the stop cut is made again, so an item may be there twice
		if got, want := slices.Compact(slices.Concat(takes.said(t)...)), []string{"next", "disconnected", "later"}; !slices.Equal(got, want) {
			t.Errorf("the new address hears %v, not %v", got, want)
		}
		if got := hears(); !reflect.DeepEqual(got, want) {
			t.Errorf("then the old address hears %v, not %v", got, want)
		}
	})
}

// A consumer that gives up on its move, which waits for a file on its way to the old
// address, finds the number moved once that file is through. Catches a number that never
// leaves an address that hangs, however often its consumer asks.
func TestAMoveItsConsumerGivesUpOnIsMade(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		old := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		defer old.Close()
		b := newRestartable(t, newStore())
		session := b.pair(t, "", `{"organization_id": "acme", "webhook_url": "`+old.URL+`"}`)

		ctx, giveUp := context.WithCancel(context.Background())
		session.handing.RLock() // as a message is while its file goes there
		moved := make(chan error, 1)
		go func() { moved <- b.Update(ctx, session, nil, deliveryAsk{Delivery: deliveryPull}) }()
		giveUp()
		session.handing.RUnlock()
		if err := <-moved; err != nil {
			t.Error(err)
		}
		b.again()
		if got, want := b.patched(t, `{}`), "200 pull  0 12"; got != want {
			t.Errorf("after a restart it answers %q, not %q", got, want)
		}
	})
}

// A logout its caller gives up on, which waits for a word its receiver hangs on, forgets the
// session once the word is through: WhatsApp has logged it out by then. Catches the next
// start saying logged_out of a number its owner logged out.
func TestALogoutItsCallerGivesUpOnIsMade(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		b := newRestartable(t, newStore())
		session := heldSession(t, b.Manager, "acme", ownNumber, 3)
		asked := logsOut(b.Manager)

		ctx, giveUp := context.WithCancel(context.Background())
		answered := b.turn(session.key()) // as a word has while it is posted
		loggedOut := make(chan error, 1)
		go func() { loggedOut <- b.Logout(ctx, session) }()
		for len(asked()) == 0 {
			time.Sleep(time.Millisecond)
		}
		giveUp()
		answered()
		if err := <-loggedOut; err != nil {
			t.Error(err)
		}
		b.again()
		if got := wordsOf(t, b.stream, session.key().String()); len(got) != 0 || b.Get(session.key()) != nil {
			t.Errorf("after a restart the stream says %v of a session its owner logged out", got)
		}
	})
}

// Contract 2's push needs the address itself: the bridge's own base is contract 1's,
// and what is no http address would never be posted to. A limit is a post's, and each pull
// names its own.
func TestAPushUnderContract2NamesAnAddress(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{OpenBSPURL: "http://127.0.0.1:1"})
	for _, body := range []string{
		`{"owner": "acme"}`,
		`{"owner": "acme", "delivery": "push"}`,
		`{"owner": "acme", "webhook_url": "/in"}`,
		`{"owner": "acme", "webhook_url": "ftp://example.org/in"}`,
		`{"owner": "acme", "delivery": "pull", "limit": 1}`,
	} {
		resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2", body)
		if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusBadRequest || code != "bad_request" {
			t.Errorf("%s: %d %s, want 400", body, resp.StatusCode, data)
		}
	}
	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "", `{"organization_id": "acme"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("contract 1's push to the bridge's own base: %d %s", resp.StatusCode, data)
	}
	pairNow(t, m, data, "5491100000100")
	if session := m.Get(sessionKey{owner: "acme", address: "5491100000100"}); session == nil ||
		session.delivery().streamed() {
		t.Errorf("contract 1's pairing made %+v, want the push it had", session)
	}
}

// A word is named and timed once, as it is kept: read twice, it says the same.
// Contract 1's push posts it as it always did.
func TestAWordSaysTheSameHoweverOftenItIsRead(t *testing.T) {
	m, session := pullHarness(t)
	m.postSessionEvent(session, "connected", nil)
	m.postSessionEvent(session, "connected", nil)
	key := session.key().String()
	first, again := readStream(t, m.stream, key, "", 0), readStream(t, m.stream, key, "", 0)
	if !reflect.DeepEqual(first, again) {
		t.Errorf("read again: %s, then %s", first, again)
	}
	var one, two SessionEvent
	_, _ = json.Unmarshal(first[0].Body, &one), json.Unmarshal(first[1].Body, &two)
	if len(one.ID) != 16 || one.ID == two.ID {
		t.Errorf("ids %q and %q, want one each", one.ID, two.ID)
	}
	if at, err := time.Parse(time.RFC3339, one.Timestamp); err != nil || time.Since(at) > time.Minute {
		t.Errorf("said at %q", one.Timestamp)
	}
	if body, _ := json.Marshal(session.word("connected", nil)); json.Valid(body) {
		var fields map[string]any
		_ = json.Unmarshal(body, &fields)
		if fields["id"] != nil || fields["timestamp"] != nil {
			t.Errorf("contract 1's word: %s", body)
		}
	}
}
