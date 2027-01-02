package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// dispatchCall is a dispatch with an Idempotency-Key, none when key is empty.
func dispatchCall(t *testing.T, server *httptest.Server, path, contract, key, body string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	if contract != "" {
		req.Header.Set(contractHeader, contract)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

// textTo is a text dispatch into a group, which reaches WhatsApp with no
// question asked of it first.
func textTo(text string) string {
	return `{"type": "message", "record": {"id": "msg_81", "conversation_address": "120363000000000001@g.us",
		"content": {"type": "text", "text": "` + text + `"}}}`
}

// sentBy is a WhatsApp that sends, counting, and answers the id it was given.
func sentBy(ids *[]types.MessageID, mu *sync.Mutex) func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	return func(_ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		*ids = append(*ids, extra.ID)
		return whatsmeow.SendResponse{ID: extra.ID, Timestamp: time.Now()}, nil
	}
}

// A send is answered with WhatsApp's own time for it, on either contract's route, and with
// the same one when its key comes again. One WhatsApp gives no time for is answered with
// none. Catches a message whose time nobody has, since it does not come back on the
// stream, and one whose time is the bridge's.
func TestASendIsAnsweredWithWhatsAppsTimeForIt(t *testing.T) {
	at := time.Date(2026, 12, 28, 11, 3, 12, 0, time.FixedZone("", -3*60*60))
	wire := &fakeWire{}
	wire.send = func(_ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		return whatsmeow.SendResponse{ID: extra.ID, Timestamp: at}, nil
	}
	_, session, server, _ := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/dispatch"
	timeOf := func(data []byte) string {
		var said struct{ Timestamp *json.RawMessage }
		if err := json.Unmarshal(data, &said); err != nil || !strings.Contains(string(data), `"status":"sent"`) {
			t.Fatalf("the answer is %s", data)
		}
		if said.Timestamp == nil {
			return ""
		}
		return string(*said.Timestamp)
	}

	const want = `"2026-12-28T14:03:12Z"`
	_, first := dispatchCall(t, server, path, "2", "k-1", textTo("hola"))
	if got := timeOf(first); got != want {
		t.Errorf("a send is answered with %s, not %s", got, want)
	}
	at = at.Add(time.Hour)
	if _, again := dispatchCall(t, server, path, "2", "k-1", textTo("hola")); string(again) != string(first) {
		t.Errorf("its key again is answered %s, not %s", again, first)
	}
	at = at.Add(-time.Hour)
	byAddress := strings.Replace(textTo("hola"), `"id"`, `"organization_address": "`+session.Address+`", "id"`, 1)
	if _, data := dispatchCall(t, server, "/dispatch", "", "", byAddress); timeOf(data) != want {
		t.Errorf("contract 1's route answers %s", data)
	}
	at = time.Time{}
	if _, data := dispatchCall(t, server, path, "2", "", textTo("hola")); timeOf(data) != "" {
		t.Errorf("one WhatsApp gives no time for is answered %s", data)
	}
}

// The words that come with a sound, a sticker, a place or contact cards are not sent, since
// WhatsApp has none there, and the answer says so. Under a picture, a video or a document
// they go. Catches a caption lost under a plain "sent".
func TestWordsWithNoPlaceAreLeftOut(t *testing.T) {
	session := &Session{Address: ownNumber}
	for kind, want := range map[string][]string{
		"audio": {"text"}, "sticker": {"text"}, "location": {"text"}, "contacts": {"text"},
		"image": nil, "video": nil, "document": nil, "edit": nil,
	} {
		if got := leftOut(session, MessageContent{Kind: kind, Text: "look"}); !reflect.DeepEqual(got, want) {
			t.Errorf("words with %s: left out %v, want %v", kind, got, want)
		}
		if got := leftOut(session, MessageContent{Kind: kind, Text: " "}); got != nil {
			t.Errorf("none with %s: left out %v", kind, got)
		}
	}
	if got := leftOut(session, MessageContent{Type: "text", Kind: "audio", Text: "look"}); got != nil {
		t.Errorf("a text, whatever kind it says: left out %v", got)
	}
	both := MessageContent{Type: "file", Kind: "audio", Text: "look", ReMessageID: "tgd.777000111.-4001.9"}
	if got := leftOut(session, both); !reflect.DeepEqual(got, []string{"re_message_id", "text"}) {
		t.Errorf("a sound with words that answers another platform's message: left out %v", got)
	}
	both.Forwarded = true
	if got := leftOut(session, both); !reflect.DeepEqual(got, []string{"text"}) {
		t.Errorf("a sound forwarded with words: left out %v", got)
	}
}

// A send says what of its content did not go: a message it answers that is none of
// WhatsApp's, or the part it quotes of one that is. Catches a reply that goes out as a
// message of its own under a plain "sent".
func TestASendSaysWhatOfItIsLeftOut(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []types.MessageID
	)
	wire := &fakeWire{}
	wire.send = sentBy(&ids, &mu)
	_, session, server, _ := readServer(t, wire)
	reply := `"re_message_id": "wmw.5491100000000.120363000000000001@g.us.5491100000200.3EB0F00"`
	for _, tc := range []struct{ content, left string }{
		{`"text": "yes"`, ``},
		{`"text": "yes", ` + reply, ``},
		{`"text": "yes", ` + reply + `, "quote": null`, ``},
		{`"text": "yes", ` + reply + `, "quote": {"text": "half", "offset": 4}`, `["quote"]`},
		{`"text": "yes", "re_message_id": "tgd.777000111.-4001.9"`, `["re_message_id"]`},
		{`"text": "yes", "re_message_id": "tgd.777000111.-4001.9", "forwarded": true`, ``},
	} {
		resp, data := dispatchCall(t, server, "/sessions/"+session.key().String()+"/dispatch", "2", "",
			`{"type": "message", "record": {"conversation_address": "120363000000000001@g.us", "content": {"type": "text", `+tc.content+`}}}`)
		var said struct {
			Status  string          `json:"status"`
			LeftOut json.RawMessage `json:"left_out"`
		}
		if err := json.Unmarshal(data, &said); err != nil || resp.StatusCode != http.StatusOK || said.Status != "sent" || string(said.LeftOut) != tc.left {
			t.Errorf("%s: %d %s, want left_out %q", tc.content, resp.StatusCode, data, tc.left)
		}
	}
}

// A consumer that sends again with the key of a send that went out gets the
// first answer back and nothing is sent twice; one that sends again while the
// first is still going is told to wait; another body under a used key is
// refused. A send WhatsApp refused for good is refused again the same way,
// without asking it.
func TestTwoDispatchesWithOneKeySendOnce(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []types.MessageID
	)
	wire := &fakeWire{}
	wire.send = sentBy(&ids, &mu)
	_, session, server, _ := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/dispatch"

	resp, first := dispatchCall(t, server, path, "", "k-1", textTo("See you at 5"))
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(first), `"external_id"`) {
		t.Fatalf("the first send: %d %s", resp.StatusCode, first)
	}
	resp, again := dispatchCall(t, server, path, "", "k-1", textTo("See you at 5"))
	if resp.StatusCode != http.StatusOK || string(again) != string(first) || resp.Header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("the same send again: %d %s, replayed %q", resp.StatusCode, again, resp.Header.Get("Idempotent-Replayed"))
	}
	resp, data := dispatchCall(t, server, path, "", "k-1", textTo("See you at 6"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusUnprocessableEntity || code != "key_reused" {
		t.Errorf("another body under the key: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("SendMessage"); n != 1 {
		t.Errorf("one key sent %d time(s)", n)
	}

	// a send still going
	release, entered := make(chan struct{}), make(chan struct{})
	wire.send = func(to types.JID, message *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		close(entered)
		<-release
		return sentBy(&ids, &mu)(to, message, extra)
	}
	done := make(chan int)
	go func() {
		resp, _ := dispatchCall(t, server, path, "", "k-2", textTo("slow"))
		done <- resp.StatusCode
	}()
	<-entered
	resp, data = dispatchCall(t, server, path, "", "k-2", textTo("slow"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusConflict || code != "in_flight" || resp.Header.Get("Retry-After") != "1" {
		t.Errorf("the key of a send still going: %d %s, Retry-After %q", resp.StatusCode, data, resp.Header.Get("Retry-After"))
	}
	close(release)
	if status := <-done; status != http.StatusOK {
		t.Errorf("the slow send: %d", status)
	}

	// a send WhatsApp refuses for good
	wire.send = func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		return whatsmeow.SendResponse{}, fmt.Errorf("%w 479", whatsmeow.ErrServerReturnedError)
	}
	resp, refused := dispatchCall(t, server, path, "", "k-3", textTo("hola"))
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("a refused send: %d %s", resp.StatusCode, refused)
	}
	resp, data = dispatchCall(t, server, path, "", "k-3", textTo("hola"))
	if resp.StatusCode != http.StatusUnprocessableEntity || string(data) != string(refused) {
		t.Errorf("a refused send again: %d %s, want %s", resp.StatusCode, data, refused)
	}
	if n := wire.asked("SendMessage"); n != 3 {
		t.Errorf("WhatsApp was asked %d time(s), want 3: k-1, k-2 and k-3 once each", n)
	}

	// the path names the session; a record naming another number is refused
	resp, data = dispatchCall(t, server, path, "", "", `{"type": "message", "record": {"organization_address": "5491100009999",
		"conversation_address": "120363000000000001@g.us", "content": {"type": "text", "text": "hola"}}}`)
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusUnprocessableEntity || code != "invalid" {
		t.Errorf("a record of another number: %d %s", resp.StatusCode, data)
	}
}

// sendServer is a bridge on st holding one pull session, whose WhatsApp is wire.
func sendServer(t *testing.T, st *Store, wire *fakeWire) (*Session, *httptest.Server) {
	t.Helper()
	openbsp := NewOpenBSP(&Config{BridgeToken: "t"})
	m := &Manager{
		store: st, openbsp: openbsp, log: waLog.Noop, sessions: map[sessionKey]*Session{},
		outbox: NewOutbox(st.DB, openbsp, waLog.Noop), stream: NewStream(st.DB, waLog.Noop),
	}
	t.Cleanup(m.outbox.Close)
	m.wire = func(*Session) waWire { return wire }
	session := &Session{Address: "5491100000000", OrganizationID: "org", how: delivery{receiver: m.stream}}
	m.sessions[session.key()] = session
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	return session, server
}

// A send that went out while its answer did not come back (a timeout, or the
// process ending in between) is sent again under the id it went out with, so
// the person gets one message and the echo names the answer's external id. A
// key the ended process was still sending is not in flight for ever.
func TestTheKeyedMessageIDSurvivesARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	var (
		mu    sync.Mutex
		ids   []types.MessageID
		first types.MessageID
	)
	wire := &fakeWire{send: func(_ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		first = extra.ID
		return whatsmeow.SendResponse{}, whatsmeow.ErrMessageTimedOut
	}}
	st := openStore(t, path)
	session, server := sendServer(t, st, wire)
	dispatch := "/sessions/" + session.key().String() + "/dispatch"
	if resp, data := dispatchCall(t, server, dispatch, "", "k-1", textTo("hola")); resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("a send that timed out: %d %s", resp.StatusCode, data)
	}
	// the process ends while it sends again
	if _, err := st.DB.Exec(`update bridge_dispatches set state = 'sending'`); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if err := st.DB.Close(); err != nil {
		t.Fatal(err)
	}

	wire = &fakeWire{send: sentBy(&ids, &mu)}
	session, server = sendServer(t, openStore(t, path), wire)
	resp, data := dispatchCall(t, server, dispatch, "", "k-1", textTo("hola"))
	var answer struct {
		ExternalID string `json:"external_id"`
	}
	if err := json.Unmarshal(data, &answer); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("the send after the restart: %d %s", resp.StatusCode, data)
	}
	if len(ids) != 1 || ids[0] != first || !strings.HasPrefix(string(first), whatsmeow.WebMessageIDPrefix) || len(first) != 22 {
		t.Fatalf("sent as %v after the restart, first as %q", ids, first)
	}
	if !strings.HasSuffix(answer.ExternalID, string(first)) {
		t.Errorf("the answer names %s, not the message's id %s", answer.ExternalID, first)
	}

	dispatchCall(t, server, dispatch, "", "k-2", textTo("hola"))
	dispatchCall(t, server, dispatch, "", "", textTo("hola"))
	if len(ids) != 3 || ids[1] == first || ids[1] == "" || ids[2] != "" {
		t.Errorf("another key sent as %q, none as %q: want its own id, and WhatsApp's own", ids[1], ids[2])
	}
}

// A send WhatsApp floods is refused 429 with Retry-After under contract 2, and
// says it sent nothing; its key is sent again once the flood is over, since
// nothing went out the first time.
func TestARateLimitedDispatchIs429AndItsKeySendsAgain(t *testing.T) {
	var (
		mu  sync.Mutex
		ids []types.MessageID
	)
	flooding := true
	wire := &fakeWire{}
	wire.send = func(to types.JID, message *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		if flooding {
			return whatsmeow.SendResponse{}, whatsmeow.ErrIQRateOverLimit
		}
		return sentBy(&ids, &mu)(to, message, extra)
	}
	_, session, server, clock := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/dispatch"

	resp, data := dispatchCall(t, server, path, "", "k-1", textTo("hola"))
	var refusal struct {
		Code       string `json:"code"`
		RetryAfter int    `json:"retry_after"`
		Sent       *bool  `json:"sent"`
	}
	if err := json.Unmarshal(data, &refusal); err != nil || resp.StatusCode != http.StatusTooManyRequests ||
		refusal.Code != "rate_limited" || refusal.RetryAfter != 10 || resp.Header.Get("Retry-After") != "10" ||
		refusal.Sent == nil || *refusal.Sent {
		t.Fatalf("a flooded send: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("SendMessage"); n != 2 {
		t.Errorf("WhatsApp was asked %d time(s), want twice: once, and once after the first rung", n)
	}
	if resp, data := dispatchCall(t, server, path, "2", "", textTo("hola")); resp.StatusCode != http.StatusTooManyRequests ||
		wire.asked("SendMessage") != 2 {
		t.Errorf("a send during the flood: %d %s, WhatsApp asked %d time(s)", resp.StatusCode, data, wire.asked("SendMessage"))
	}

	clock.advance(10 * time.Second)
	flooding = false
	if resp, data := dispatchCall(t, server, path, "", "k-1", textTo("hola")); resp.StatusCode != http.StatusOK ||
		resp.Header.Get("Idempotent-Replayed") != "" || len(ids) != 1 {
		t.Errorf("the key after the flood: %d %s, sent %v", resp.StatusCode, data, ids)
	}
}
