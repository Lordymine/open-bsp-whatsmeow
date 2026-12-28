package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

var channelJID = types.NewJID("120363400000000001", types.NewsletterServer)

func channelMeta(role types.NewsletterRole) *types.NewsletterMetadata {
	return &types.NewsletterMetadata{
		ID:         channelJID,
		ThreadMeta: types.NewsletterThreadMetadata{Name: types.NewsletterText{Text: "Obra al día"}},
		ViewerMeta: &types.NewsletterViewerMetadata{Role: role},
	}
}

// The account runs a channel as its owner or an admin; following it, or
// guesting, runs nothing, and neither does metadata that names no role.
func TestChannelOf(t *testing.T) {
	for role, runs := range map[types.NewsletterRole]bool{
		types.NewsletterRoleOwner:      true,
		types.NewsletterRoleAdmin:      true,
		types.NewsletterRoleSubscriber: false,
		types.NewsletterRoleGuest:      false,
	} {
		if c := channelOf(channelMeta(role)); c.runs != runs || c.name != "Obra al día" {
			t.Errorf("%s: %+v", role, c)
		}
	}
	bare := channelMeta(types.NewsletterRoleOwner)
	bare.ViewerMeta = nil
	if channelOf(bare).runs {
		t.Error("no viewer metadata says the account runs nothing")
	}
}

// A channel's role is read once and kept, a followed one included; a channel
// that cannot be read keeps nothing, so its next post asks again.
func TestReadChannelKeepsTheRole(t *testing.T) {
	session := &Session{Address: "5491100000009"}
	reads := 0
	read := func(context.Context, types.JID) (*types.NewsletterMetadata, error) {
		reads++
		return channelMeta(types.NewsletterRoleSubscriber), nil
	}
	if c, ok := readChannel(session, channelJID, read); !ok || c.runs {
		t.Fatalf("followed: %+v %v", c, ok)
	}
	readChannel(session, channelJID, read)
	if reads != 1 {
		t.Errorf("a kept channel is not read again: %d reads", reads)
	}
	session.forgetChannel(channelJID.String())
	readChannel(session, channelJID, read)
	if reads != 2 {
		t.Errorf("a channel the account left is read again: %d reads", reads)
	}

	other := types.NewJID("120363400000000002", types.NewsletterServer)
	failing := func(context.Context, types.JID) (*types.NewsletterMetadata, error) {
		return nil, errors.New("timed out")
	}
	if _, ok := readChannel(session, other, failing); ok {
		t.Error("an unreadable channel has no standing")
	}
	if _, ok := session.cachedChannel(other.String()); ok {
		t.Error("an unreadable channel keeps nothing")
	}
}

// A channel the account runs is addressed by its JID, and its post is the
// account's: the session's own number writes it, in the id as on the message.
// A followed one is no chat at all.
func TestChannelAddresses(t *testing.T) {
	session := &Session{Address: "5491100000009"}
	session.noteChannel(channelJID.String(), channelMeta(types.NewsletterRoleAdmin))
	post := types.MessageSource{Chat: channelJID, Sender: channelJID, IsFromMe: true}
	if got := conversationAddressFor(session, post); got != "120363400000000001@newsletter" {
		t.Errorf("conversation = %q", got)
	}
	if got := chatSegment(session, post); got != "120363400000000001" {
		t.Errorf("chat segment = %q", got)
	}
	if got := senderAddressFor(session, post); got != session.Address {
		t.Errorf("sender = %q, want the account", got)
	}
	if got := authorSegment(session, types.MessageInfo{MessageSource: post}); got != session.Address {
		t.Errorf("author segment = %q, want the account", got)
	}
	// a revoke's key names a post, and every post is the account's
	if got := keySender(session, post, session.Address, false, ""); got != session.Address {
		t.Errorf("a key in a channel = %q, want the account", got)
	}
	if address, ok := chatAddress(session, channelJID); !ok || address != "120363400000000001@newsletter" {
		t.Errorf("a run channel's room address: %q %v", address, ok)
	}
	if session.channelName(channelJID.String()) != "Obra al día" {
		t.Errorf("name = %q", session.channelName(channelJID.String()))
	}

	followed := types.NewJID("120363400000000003", types.NewsletterServer)
	session.noteChannel(followed.String(), channelMeta(types.NewsletterRoleSubscriber))
	if _, ok := chatAddress(session, followed); ok {
		t.Error("a followed channel is no conversation")
	}
}

// roomsOf is every room line of a stream, in order.
func roomsOf(t *testing.T, items []StreamItem) (rooms []WebhookRoom) {
	t.Helper()
	for _, item := range items {
		var batch WebhookBatch
		if item.Type == itemBatch && json.Unmarshal(item.Body, &batch) == nil {
			rooms = append(rooms, batch.Rooms...)
		}
	}
	return rooms
}

// madeNow is WhatsApp's answer to the device that makes the channel: its id and when,
// and neither the role nor, sometimes, the name.
func madeNow() *types.NewsletterMetadata {
	meta := &types.NewsletterMetadata{ID: channelJID}
	meta.ThreadMeta.CreationTime.Time = time.Now().Truncate(time.Second)
	return meta
}

// A channel made is the account's from its answer on: it is answered as its owner's, said
// once in a room line, whether WhatsApp's event of it comes too, first or never, and
// what is posted in it is delivered. A body asking for what no channel is makes nothing.
// Catches a channel nobody hears of until it is posted in, one said twice, and one made
// as a group.
func TestAChannelIsMade(t *testing.T) {
	const want = `{"address":"120363400000000001@newsletter","kind":"channel","name":"Offers","admin":true,"broadcast":true,"not_added":[]}`
	for _, told := range []string{"never", "after the answer", "before the answer"} {
		t.Run("the event comes "+told, func(t *testing.T) {
			m, session, wire, server := chatServer(t, `{"revision": "a", "mode": "all"}`)
			event := func() {
				heard := madeNow()
				heard.ThreadMeta.Name.Text = "Offers"
				heard.ViewerMeta = &types.NewsletterViewerMetadata{Role: types.NewsletterRoleOwner}
				handled(t, m, session, &events.NewsletterJoin{NewsletterMetadata: *heard})
			}
			var asked []string
			wire.createChannel = func(name string) (*types.NewsletterMetadata, error) {
				asked = append(asked, name)
				if told == "before the answer" {
					event()
				}
				return madeNow(), nil
			}
			path := "/sessions/" + session.key().String() + "/chats"
			resp, data := contractCall(t, server, http.MethodPost, path, "", `{"kind": "channel", "name": " Offers "}`)
			if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(data)) != want {
				t.Fatalf("a channel made is %d %s", resp.StatusCode, data)
			}
			if told == "after the answer" {
				event()
			}
			post := messageFrom(channelJID, "M1", &waE2E.Message{Conversation: proto.String("from the phone")})
			post.Info.Chat, post.Info.IsFromMe = channelJID, true
			handled(t, m, session, post)

			items := readStream(t, m.stream, session.key().String(), "", 0)
			rooms := roomsOf(t, items)
			if len(rooms) != 1 || !rooms[0].Created || rooms[0].Address != channelJID.String() || rooms[0].Name != "Offers" ||
				!rooms[0].Broadcast || rooms[0].By == nil || rooms[0].By.Address != session.Address {
				t.Errorf("the stream says of the room %+v, want that it was made, once", rooms)
			}
			if n := len(saidIn(t, items)); n != 1 {
				t.Errorf("%d messages, want the post", n)
			}

			for _, body := range []string{
				`{"kind": "channel", "name": "Offers", "members": ["` + anaJID.User + `"]}`,
				`{"kind": "channel"}`, `{"kind": "forum", "name": "Offers"}`,
			} {
				resp, data := contractCall(t, server, http.MethodPost, path, "", body)
				if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusUnprocessableEntity || code != "invalid" {
					t.Errorf("%s answered %d %s", body, resp.StatusCode, data)
				}
			}
			if !reflect.DeepEqual(asked, []string{"Offers"}) || wire.asked("CreateGroup") != 0 {
				t.Errorf("made channels %q and %d group(s), want one channel", asked, wire.asked("CreateGroup"))
			}
		})
	}
}

// The answer to a channel made waits for nothing the session is doing: not for the file of
// a message heard before it. Then the channel is known, and its line is on the stream, one
// line when its event is heard at the same time. Catches a consumer that gives up on the
// answer and makes the channel again, and one told twice that it was made.
func TestAChannelMadeWaitsForNoFile(t *testing.T) {
	m, session, wire, server := chatServer(t, `{"revision": "a", "mode": "all"}`)
	started, arrives := make(chan struct{}), make(chan struct{})
	wire.download = func(whatsmeow.DownloadableMessage) ([]byte, error) {
		close(started)
		<-arrives
		return []byte("%PDF"), nil
	}
	wire.createChannel = func(string) (*types.NewsletterMetadata, error) { return madeNow(), nil }
	var file sync.WaitGroup
	file.Go(func() { m.handleEvent(session, documentFrom("file", 4)) })
	<-started
	path := "/sessions/" + session.key().String() + "/chats"
	made := make(chan int, 1)
	go func() {
		resp, _ := contractCall(t, server, http.MethodPost, path, "", `{"kind": "channel", "name": "Offers"}`)
		made <- resp.StatusCode
	}()
	select {
	case status := <-made:
		if status != http.StatusOK {
			t.Errorf("a channel made beside a file is %d", status)
		}
	case <-time.After(5 * time.Second):
		t.Error("a channel made waits for a file")
	}
	if resp, data := contractCall(t, server, http.MethodGet, path+"/"+channelJID.String(), "", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the channel just made is %d %s", resp.StatusCode, data)
	}
	if rooms := roomsOf(t, readStream(t, m.stream, session.key().String(), "", 0)); len(rooms) != 1 || !rooms[0].Created {
		t.Errorf("before the file is here the stream says %+v", rooms)
	}
	close(arrives)
	file.Wait()

	const channels = 50
	for i := range channels {
		meta := channelMeta(types.NewsletterRoleOwner)
		meta.ID = types.NewJID(fmt.Sprintf("1203634000000001%02d", i), types.NewsletterServer)
		start := make(chan struct{})
		var all sync.WaitGroup
		for range 16 {
			all.Go(func() {
				<-start
				m.heard(session, &events.NewsletterJoin{NewsletterMetadata: *meta})
			})
		}
		close(start)
		all.Wait()
	}
	var said int
	if err := m.store.DB.QueryRow(`select count(*) from bridge_stream where payload like '%"created":true%'`).Scan(&said); err != nil ||
		said != 1+channels {
		t.Errorf("%d channels made are said %d times (%v)", 1+channels, said, err)
	}
}

// WhatsApp says no to a channel in its own answers' form, and its word passes through: a
// no is a refusal, its rate is waited for, and an answer that names no channel, does not
// read or says WhatsApp failed leaves in doubt whether there is one. Catches a refusal
// answered as a lost call, after which nobody makes the channel, and a channel made that
// is answered as refused, after which it is made twice.
func TestAChannelNotMade(t *testing.T) {
	says := func(code int) error {
		return types.GraphQLErrors{{Extensions: types.GraphQLErrorExtensions{ErrorCode: code}, Message: "no"}}
	}
	for _, c := range []struct {
		what   string
		made   *types.NewsletterMetadata
		err    error
		status int
		code   string
	}{
		{"terms not accepted", nil, says(403), http.StatusForbidden, "forbidden"},
		{"a name it does not take", nil, says(400), http.StatusUnprocessableEntity, "refused"},
		{"too many", nil, says(429), http.StatusTooManyRequests, "rate_limited"},
		{"its own failure", nil, says(500), http.StatusGatewayTimeout, "unconfirmed"},
		{"no code", nil, says(0), http.StatusGatewayTimeout, "unconfirmed"},
		{"no answer", nil, whatsmeow.ErrIQTimedOut, http.StatusGatewayTimeout, "unconfirmed"},
		{"a line lost", nil, &whatsmeow.DisconnectedError{Action: "info query"}, http.StatusGatewayTimeout, "unconfirmed"},
		{"no channel in the answer", nil, nil, http.StatusGatewayTimeout, "unconfirmed"},
		{"a channel with no id", &types.NewsletterMetadata{}, nil, http.StatusGatewayTimeout, "unconfirmed"},
		{"an answer that does not read", nil, errors.New("unexpected end of JSON input"), http.StatusGatewayTimeout, "unconfirmed"},
	} {
		m, session, server, _ := readServer(t, &fakeWire{
			createChannel: func(string) (*types.NewsletterMetadata, error) { return c.made, c.err }})
		resp, data := contractCall(t, server, http.MethodPost, "/sessions/"+session.key().String()+"/chats", "",
			`{"kind": "channel", "name": "Offers"}`)
		if code, _ := refusalOf(t, data); resp.StatusCode != c.status || code != c.code {
			t.Errorf("%s: %d %s, want %d %s", c.what, resp.StatusCode, data, c.status, c.code)
		}
		if rooms := roomsOf(t, readStream(t, m.stream, session.key().String(), "", 0)); len(rooms) != 0 {
			t.Errorf("%s: a room is said: %+v", c.what, rooms)
		}
	}
}

// Whose arrival in a channel is a line: the one who made it. One followed, or run by
// another who made the account an admin, is no channel made. And a line the store did not
// take is written on its next try, the channel still unsaid until then. Catches a channel
// somebody else made said to be the account's, and one whose only line is lost in silence.
func TestOnlyTheChannelsOwnerMadeIt(t *testing.T) {
	m, session, _ := ruledHarness(t, `{"revision": "a", "mode": "all"}`)
	m.ackedRetry = []time.Duration{time.Millisecond, time.Millisecond}
	key := session.key().String()
	said := func() []WebhookRoom { return roomsOf(t, readStream(t, m.stream, key, "", 0)) }
	for i, role := range []types.NewsletterRole{types.NewsletterRoleSubscriber, types.NewsletterRoleAdmin} {
		meta := channelMeta(role)
		meta.ID = types.NewJID(fmt.Sprintf("12036340000000001%d", i), types.NewsletterServer)
		handled(t, m, session, &events.NewsletterJoin{NewsletterMetadata: *meta})
	}
	if rooms := said(); len(rooms) != 0 {
		t.Fatalf("a channel followed or administered says %+v", rooms)
	}

	restore := failInserts(t, m.store, "")
	m.log = warnHook{Logger: waLog.Noop, warned: func(string) { restore(); restore = func() {} }}
	own := channelMeta(types.NewsletterRoleOwner)
	own.ThreadMeta.CreationTime.Time = roomAt
	handled(t, m, session, &events.NewsletterJoin{NewsletterMetadata: *own})
	if rooms := said(); len(rooms) != 1 || !rooms[0].Created || rooms[0].Timestamp != roomAt.Format(time.RFC3339) {
		t.Errorf("a channel made whose line the store took on its second try says %+v", rooms)
	}
}

// What whatsmeow says of a broadcast list's message: the chat is the list and
// the author its participant. Received, the live wire flags it a group and
// IsIncomingBroadcast holds; the history import flags nothing. Either way the
// list keeps its address and the author is who wrote it; the account's own
// message to a list is the account's, at the list.
func TestBroadcastListAddresses(t *testing.T) {
	session := &Session{Address: "5491100000009"}
	list := types.NewJID("1731234567", types.BroadcastServer)
	ana := types.NewJID("5491100000001", types.DefaultUserServer)

	live := types.MessageSource{Chat: list, Sender: ana, IsGroup: true}
	history := types.MessageSource{Chat: list, Sender: ana}
	for name, source := range map[string]types.MessageSource{"live": live, "history": history} {
		if got := conversationAddressFor(session, source); got != "1731234567@broadcast" {
			t.Errorf("%s: conversation = %q", name, got)
		}
		if got := senderAddressFor(session, source); got != ana.User {
			t.Errorf("%s: sender = %q, want the author", name, got)
		}
		if got := chatSegment(session, source); got != list.User {
			t.Errorf("%s: chat segment = %q", name, got)
		}
	}
	if !live.IsIncomingBroadcast() {
		t.Error("a list's message from somebody else is an incoming broadcast")
	}

	own := types.MessageSource{Chat: list, Sender: types.NewJID(session.Address, types.DefaultUserServer), IsFromMe: true}
	if got := conversationAddressFor(session, own); got != "1731234567@broadcast" {
		t.Errorf("own: conversation = %q", got)
	}
	if got := senderAddressFor(session, own); got != session.Address {
		t.Errorf("own: sender = %q", got)
	}
	if own.IsIncomingBroadcast() {
		t.Error("the account's own message to its list is no incoming broadcast")
	}
	if address, ok := chatAddress(session, list); !ok || address != "1731234567@broadcast" {
		t.Errorf("a list's room address: %q %v", address, ok)
	}
}
