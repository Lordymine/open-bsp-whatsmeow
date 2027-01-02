package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
)

// failsEveryChange is a WhatsApp every change of which fails with what err says now.
func failsEveryChange(err *error) *fakeWire {
	return &fakeWire{
		send: func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
			return whatsmeow.SendResponse{}, *err
		},
		create: func(whatsmeow.ReqCreateGroup) (*types.GroupInfo, error) { return nil, *err },
		seats: func(types.JID, []types.JID, whatsmeow.ParticipantChange) ([]types.GroupParticipant, error) {
			return nil, *err
		},
		write: func(string, types.JID) error { return *err },
		patch: func() error { return *err },
		groupInfo: func(jid types.JID) (*types.GroupInfo, error) {
			return &types.GroupInfo{JID: jid, Participants: []types.GroupParticipant{{JID: anaJID}}}, nil
		},
	}
}

// WhatsApp takes a message and its answer never comes: nobody knows whether it went
// out, and the answer is 504 unconfirmed, with nothing about having been sent. Under
// its key the same send goes out again under the id it had, which settles it. Catches
// a consumer told that nothing went out, who sends it twice.
func TestAnAnswerThatIsLostIsNotARefusal(t *testing.T) {
	var ids []types.MessageID
	wire := &fakeWire{}
	wire.send = func(_ types.JID, _ *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		if ids = append(ids, extra.ID); len(ids) == 1 {
			return whatsmeow.SendResponse{}, whatsmeow.ErrMessageTimedOut
		}
		return whatsmeow.SendResponse{ID: extra.ID, Timestamp: time.Now()}, nil
	}
	_, session, server, _ := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/dispatch"

	resp, data := dispatchCall(t, server, path, "", "k-1", textTo("See you at 5"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusGatewayTimeout || code != "unconfirmed" ||
		strings.Contains(string(data), `"sent"`) {
		t.Fatalf("a lost answer: %d %s", resp.StatusCode, data)
	}
	resp, data = dispatchCall(t, server, path, "", "k-1", textTo("See you at 5"))
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Idempotent-Replayed") != "" ||
		len(ids) != 2 || ids[0] != ids[1] || !strings.Contains(string(data), string(ids[0])) {
		t.Errorf("sent again under its key, as %v: %d %s", ids, resp.StatusCode, data)
	}
}

// Every call that changes something says so when nobody knows whether it was done, and
// says that nothing was when that is known. Catches a second group made, and a contact
// or a seat reported unchanged that is not.
func TestEveryChangeCanBeUnconfirmed(t *testing.T) {
	var failure error
	wire := failsEveryChange(&failure)
	_, session, server, _ := readServer(t, wire)
	base := "/sessions/" + session.key().String()
	group := base + "/chats/120363000000000001@g.us"
	ana := `{"members": ["` + anaJID.User + `"]}`
	changes := map[string]struct{ method, path, body string }{
		"a message": {http.MethodPost, base + "/dispatch", textTo("hola")},
		"a contact": {http.MethodPost, base + "/dispatch",
			`{"type": "contact", "contact": {"name": "Ana"}, "record": {"conversation_address": "` + anaJID.User + `"}}`},
		"a group made":    {http.MethodPost, base + "/chats", `{"name": "Ops", "members": ["` + anaJID.User + `"]}`},
		"a group renamed": {http.MethodPatch, group, `{"name": "Ops 2"}`},
		"a group left":    {http.MethodDelete, group, ""},
		"a seat filled":   {http.MethodPost, group + "/members", ana},
		"a seat emptied":  {http.MethodDelete, group + "/members", ana},
	}
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{whatsmeow.ErrIQTimedOut, http.StatusGatewayTimeout, "unconfirmed"},
		{&whatsmeow.DisconnectedError{Action: "info query"}, http.StatusGatewayTimeout, "unconfirmed"},
		{&whatsmeow.IQError{Code: 503, Text: "service-unavailable"}, http.StatusGatewayTimeout, "unconfirmed"},
		{&whatsmeow.ElementMissingError{Tag: "group", In: "response to create group query"}, http.StatusGatewayTimeout, "unconfirmed"},
		{fmt.Errorf("failed to get device list: %w", whatsmeow.ErrIQTimedOut), http.StatusServiceUnavailable, "upstream"},
		{whatsmeow.ErrIQNotAcceptable, http.StatusUnprocessableEntity, "refused"},
	} {
		failure = c.err
		for what, change := range changes {
			resp, data := contractCall(t, server, change.method, change.path, "2", change.body)
			code, _ := refusalOf(t, data)
			if resp.StatusCode != c.status || code != c.code {
				t.Errorf("%s that fails with %q: %d %s, want %d %s", what, c.err, resp.StatusCode, data, c.status, c.code)
			}
			if c.code == "unconfirmed" && strings.Contains(string(data), `"sent"`) {
				t.Errorf("%s that fails with %q says whether it was sent: %s", what, c.err, data)
			}
		}
	}
}

// A call that WhatsApp fails on, or leaves unanswered, is 503 upstream while the session
// has its link as the call ends, and not_connected once it has none, whatever was asked;
// and a failure nobody asked WhatsApp for is neither. Catches one person's profile that
// fails read as a number that is away, and a chat given up on for the bridge's own store.
func TestACallWhatsAppFailsOnSaysWhetherTheLinkIsUp(t *testing.T) {
	m, session, _, _, server, _ := historyHarness(t, "")
	handled(t, m, session, textFrom("A1", "hola"))
	var (
		failure error
		cut     bool // the link goes with the call
	)
	wire := &fakeWire{}
	m.wire = func(*Session) waWire { return wire }
	fails := func() error {
		wire.down = cut
		return failure
	}
	wire.onWhatsApp = func([]string) ([]types.IsOnWhatsAppResponse, error) { return nil, fails() }
	wire.groupInfo = func(types.JID) (*types.GroupInfo, error) { return nil, fails() }
	wire.joined = func() ([]*types.GroupInfo, error) { return nil, fails() }
	wire.channel = func(types.JID) (*types.NewsletterMetadata, error) { return nil, fails() }
	wire.send = func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		return whatsmeow.SendResponse{}, fails()
	}
	base := "/sessions/" + session.key().String()
	calls := map[string]struct{ method, path, body string }{
		"a person":            {http.MethodGet, base + "/people/5491100000200", ""},
		"a person's picture":  {http.MethodGet, base + "/people/5491100000200/picture", ""},
		"the chats":           {http.MethodGet, base + "/chats", ""},
		"a chat":              {http.MethodGet, base + "/chats/120363000000000001@g.us", ""},
		"a chat's members":    {http.MethodGet, base + "/chats/120363000000000001@g.us/members", ""},
		"a channel's picture": {http.MethodGet, base + "/chats/120363000000000002@newsletter/picture", ""},
		"a history request":   {http.MethodPost, base + "/chats/" + anaJID.User + "/history", `{"count": 10}`},
		"a send's look-up": {http.MethodPost, base + "/dispatch",
			`{"type": "message", "record": {"conversation_address": "5491100000200", "content": {"type": "text", "text": "hola"}}}`},
	}
	for _, failure = range []error{
		whatsmeow.ErrIQTimedOut,
		&whatsmeow.IQError{Code: 503, Text: "service-unavailable"},
		&whatsmeow.DisconnectedError{Action: "info query"},
	} {
		for want, gone := range map[string]bool{"upstream": false, "not_connected": true} {
			for what, call := range calls {
				wire.down, cut = false, gone
				resp, data := contractCall(t, server, call.method, call.path, "2", call.body)
				if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != want {
					t.Errorf("%s that fails with %q, the link gone %v: %d %s, want 503 %s", what, failure, gone, resp.StatusCode, data, want)
				}
			}
		}
	}

	answer := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set(contractHeader, "2")
	withContract(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sendError(w, r, &net.OpError{Op: "dial", Err: errors.New("connection refused")})
	})).ServeHTTP(answer, r)
	if code, _ := refusalOf(t, answer.Body.Bytes()); answer.Code != http.StatusServiceUnavailable || code != "unavailable" {
		t.Errorf("a store out of reach: %d %s, want 503 unavailable", answer.Code, answer.Body)
	}
}

// What the library's error says of a call: that it never left, that WhatsApp refused it,
// or neither, and then it may have been done. Catches a message on its way said not to
// be, and a send that never left kept from being made again.
func TestMayHaveHappened(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{whatsmeow.ErrMessageTimedOut, true},
		{context.Canceled, true},
		{&whatsmeow.DisconnectedError{Action: "message send (retry)"}, true},
		{socket.ErrSocketClosed, true},    // the line it was made again on
		{whatsmeow.ErrNotConnected, true}, // the same
		{&whatsmeow.IQError{Code: 500}, true},
		{&whatsmeow.IQError{}, true},
		{fmt.Errorf("%w 503", whatsmeow.ErrServerReturnedError), true},
		{types.GraphQLErrors{{Extensions: types.GraphQLErrorExtensions{ErrorCode: 500}}}, true},
		{waBinary.ErrorList{errors.New("no id")}, true},
		{fmt.Errorf("failed to send message node: %w", context.Canceled), true},
		{fmt.Errorf("failed to fetch app state after sending update: %w", errors.New("no key")), true},

		{fmt.Errorf("failed to send message node: %w", socket.ErrSocketClosed), false},
		{fmt.Errorf("failed to get group members: %w", whatsmeow.ErrIQTimedOut), false},
		{fmt.Errorf("failed to get user info for %s to fill LID cache: %w", anaJID, context.DeadlineExceeded), false},
		{fmt.Errorf("%w 479", whatsmeow.ErrServerReturnedError), false},
		{whatsmeow.ErrIQRateOverLimit, false},
		{whatsmeow.ErrIQForbidden, false},
		{types.GraphQLErrors{{Extensions: types.GraphQLErrorExtensions{ErrorCode: 429}}}, false},
		{whatsmeow.ErrUnknownServer, false},
	} {
		if got := mayHaveHappened(c.err); got != c.want {
			t.Errorf("%v: %v, want %v", c.err, got, c.want)
		}
	}
}

// The library says in the words of its errors alone how far a send got, and these are
// its own, with no line to send on: to a group, to a person and to a channel. Catches a
// new version of it that words them another way, after which a send that never left
// would read as one that may have.
func TestTheLibrarysErrorsBeforeASend(t *testing.T) {
	ctx := context.Background()
	_, session, _ := readingHarness(t)
	session.Client.Store.LID = types.JID{User: "102030405060709", Device: 1, Server: types.HiddenUserServer}
	if err := session.Client.Store.LIDs.PutLIDMapping(ctx, types.NewJID("102030405060708", types.HiddenUserServer), anaJID); err != nil {
		t.Fatal(err)
	}
	text := "hola"
	for _, to := range []types.JID{
		types.NewJID("120363000000000001", types.GroupServer), anaJID, bobJID,
		types.NewJID("120363000000000002", types.NewsletterServer),
	} {
		_, err := session.Client.SendMessage(ctx, to, &waE2E.Message{Conversation: &text})
		if !errors.Is(err, whatsmeow.ErrNotConnected) || mayHaveHappened(err) {
			t.Errorf("a send to %s with no line fails with %v, which reads as one that may have gone", to, err)
		}
	}
}

// A line that goes while a call waits for the account's limit is known not to have
// carried it: 503 not_connected.
func TestACallWhoseLineWentWhileItWaitedNeverLeft(t *testing.T) {
	var flood error = whatsmeow.ErrIQRateOverLimit
	wire := failsEveryChange(&flood)
	m, session, server, clock := readServer(t, wire)
	m.limits.sleep = func(_ context.Context, d time.Duration) error {
		clock.advance(d)
		wire.down = true
		return nil
	}
	resp, data := dispatchCall(t, server, "/sessions/"+session.key().String()+"/dispatch", "", "", textTo("hola"))
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "not_connected" ||
		wire.asked("SendMessage") != 1 {
		t.Errorf("a send whose line went while it waited: %d %s, sent %d time(s)", resp.StatusCode, data, wire.asked("SendMessage"))
	}
}

// Contract 1 has no word for a send nobody knows of, and its consumers go on getting
// the status and the text its cause had: 503 for what may clear, 422 for the rest.
// Catches a 504, or contract 2's words, reaching a consumer that never asked for them.
func TestALostAnswerIsContract1sAsItWas(t *testing.T) {
	var failure error
	wire := failsEveryChange(&failure)
	_, session, server, _ := readServer(t, wire)
	body := strings.Replace(textTo("hola"), `"id": "msg_81",`, `"id": "msg_81", "organization_address": "`+session.Address+`",`, 1)
	for _, c := range []struct {
		err    error
		status int
	}{
		{whatsmeow.ErrMessageTimedOut, http.StatusServiceUnavailable},
		{&whatsmeow.DisconnectedError{Action: "message send"}, http.StatusServiceUnavailable},
		{fmt.Errorf("%w 503", whatsmeow.ErrServerReturnedError), http.StatusUnprocessableEntity},
	} {
		failure = c.err
		if resp, data := dispatchCall(t, server, "/dispatch", "", "", body); resp.StatusCode != c.status ||
			strings.TrimSpace(string(data)) != c.err.Error() {
			t.Errorf("a send that fails with %q: %d %s, want %d and its words", c.err, resp.StatusCode, data, c.status)
		}
	}
}
