package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// fakeWire answers for WhatsApp, linked, and counts what it is asked.
type fakeWire struct {
	mu         sync.Mutex
	calls      map[string]int
	onWhatsApp func([]string) ([]types.IsOnWhatsAppResponse, error)
	groupInfo  func(types.JID) (*types.GroupInfo, error)
	picture    func(types.JID, *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error)
	send       func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	download   func(whatsmeow.DownloadableMessage) ([]byte, error)

	// the account's groups, read whole (joined_test.go), and the writes on them
	// (chatlist_test.go)
	joined func() ([]*types.GroupInfo, error)
	create func(whatsmeow.ReqCreateGroup) (*types.GroupInfo, error)
	seats  func(types.JID, []types.JID, whatsmeow.ParticipantChange) ([]types.GroupParticipant, error)
	link   func(context.Context, types.JID) (string, error) // a group's, as it stands
	write  func(call string, group types.JID) error         // a rename, a leave
	patch  func() error                                     // of the address book
	logout func() error                                     // of the device
	down   bool                                             // no link

	// a channel made and read, and what is at a path on the media servers
	createChannel func(name string) (*types.NewsletterMetadata, error)
	channel       func(types.JID) (*types.NewsletterMetadata, error)
	path          func(string) ([]byte, error)
}

func (f *fakeWire) CreateNewsletter(_ context.Context, params whatsmeow.CreateNewsletterParams) (*types.NewsletterMetadata, error) {
	f.count("CreateNewsletter")
	return f.createChannel(params.Name)
}

func (f *fakeWire) GetNewsletterInfo(_ context.Context, jid types.JID) (*types.NewsletterMetadata, error) {
	f.count("GetNewsletterInfo")
	return f.channel(jid)
}

func (f *fakeWire) DownloadMediaWithOnlyPath(_ context.Context, path string) ([]byte, error) {
	f.count("DownloadMediaWithOnlyPath")
	return f.path(path)
}

func (f *fakeWire) Logout(context.Context) error {
	f.count("Logout")
	if f.logout == nil {
		return errors.New("no link to log out on")
	}
	return f.logout()
}

func (f *fakeWire) Download(_ context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error) {
	f.count("Download")
	if f.download == nil {
		return nil, errors.New("no medium to download")
	}
	return f.download(msg)
}

func (f *fakeWire) count(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[call]++
}

func (f *fakeWire) asked(call string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[call]
}

func (f *fakeWire) IsConnected() bool { return !f.down }

func (f *fakeWire) IsOnWhatsApp(_ context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error) {
	f.count("IsOnWhatsApp")
	return f.onWhatsApp(phones)
}

func (f *fakeWire) GetGroupInfo(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
	f.count("GetGroupInfo")
	return f.groupInfo(jid)
}

func (f *fakeWire) GetProfilePictureInfo(_ context.Context, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
	f.count("GetProfilePictureInfo")
	return f.picture(jid, params)
}

func (f *fakeWire) SendMessage(_ context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	f.count("SendMessage")
	var req whatsmeow.SendRequestExtra
	if len(extra) > 0 {
		req = extra[0]
	}
	return f.send(to, message, req)
}

// testClock is the limits' clock, which a wait moves on instead of sleeping.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) read() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// readServer is a pull session's bridge whose WhatsApp is wire, on a clock that
// moves only when told to, or when the bridge waits.
func readServer(t *testing.T, wire *fakeWire) (*Manager, *Session, *httptest.Server, *testClock) {
	t.Helper()
	m, session := pullHarness(t)
	m.wire = func(*Session) waWire { return wire }
	clock := &testClock{now: time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)}
	m.limits.now = clock.read
	m.limits.sleep = func(_ context.Context, d time.Duration) error { clock.advance(d); return nil }
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	return m, session, server, clock
}

// refusalOf reads a contract 2 refusal.
func refusalOf(t *testing.T, data []byte) (code string, retryAfter int) {
	t.Helper()
	var refusal struct {
		Code       string `json:"code"`
		RetryAfter int    `json:"retry_after"`
	}
	if err := json.Unmarshal(data, &refusal); err != nil {
		t.Fatalf("a refusal that is no JSON: %q", data)
	}
	return refusal.Code, refusal.RetryAfter
}

// With the account's budget for reading people spent, a consumer's read is
// refused before it reaches WhatsApp, saying how many seconds are left to the
// next slot: 429 on contract 2's route, and 503 on contract 1's /profiles. A 4xx
// there would reach OpenBSP, whose dispatcher reads it as for good.
func TestAPeopleReadPastTheBudgetIsRefusedWithTheSecondsToTheNextSlot(t *testing.T) {
	wire := &fakeWire{onWhatsApp: func([]string) ([]types.IsOnWhatsAppResponse, error) {
		return nil, errors.New("WhatsApp was asked")
	}}
	m, session, server, clock := readServer(t, wire)
	if wait := m.limits.reserve(session.Address, familyPeople, PROFILE_BATCH); wait != 0 {
		t.Fatalf("an unspent budget waits %s", wait)
	}
	clock.advance(3 * time.Second)

	resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/people/+5491100000200", "", "")
	if code, after := refusalOf(t, data); resp.StatusCode != http.StatusTooManyRequests || code != "rate_limited" ||
		after != 7 || resp.Header.Get("Retry-After") != "7" {
		t.Errorf("contract 2's read: %d Retry-After %q %s", resp.StatusCode, resp.Header.Get("Retry-After"), data)
	}
	resp, data = contractCall(t, server, http.MethodGet, "/profiles/"+session.Address+"/5491100000200", "2", "")
	if code, after := refusalOf(t, data); resp.StatusCode != http.StatusTooManyRequests || code != "rate_limited" || after != 7 {
		t.Errorf("contract 1's read, asking for 2: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("IsOnWhatsApp"); n != 0 {
		t.Errorf("WhatsApp was asked %d time(s) past the budget", n)
	}

	// the slot frees
	clock.advance(7 * time.Second)
	wire.onWhatsApp = func([]string) ([]types.IsOnWhatsAppResponse, error) { return nil, nil }
	resp, data = contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/people/+5491100000200", "", "")
	if resp.StatusCode != http.StatusOK {
		t.Errorf("a read once a slot is free: %d %s", resp.StatusCode, data)
	}
}

// WhatsApp refusing a read for its rate starts a flood: the bridge sits out its
// first rung, five seconds, and asks once more; refused again, it answers 429 for
// the next rung, and every read of people after is refused at once, so a burst
// never reaches WhatsApp while it floods the account. Once the flood is over, a
// read goes through and the ladder starts over.
func TestAFloodRefusesEveryReadOfItsFamilyAtOnce(t *testing.T) {
	flooding := true
	wire := &fakeWire{onWhatsApp: func([]string) ([]types.IsOnWhatsAppResponse, error) {
		if flooding {
			return nil, whatsmeow.ErrIQRateOverLimit
		}
		return []types.IsOnWhatsAppResponse{}, nil
	}}
	_, session, server, clock := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/people/5491100000200"

	resp, data := contractCall(t, server, http.MethodGet, path, "", "")
	if code, after := refusalOf(t, data); resp.StatusCode != http.StatusTooManyRequests || code != "rate_limited" || after != 10 {
		t.Errorf("a read WhatsApp floods twice: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("IsOnWhatsApp"); n != 2 {
		t.Errorf("WhatsApp was asked %d time(s), want twice: once, and once after the first rung", n)
	}
	resp, data = contractCall(t, server, http.MethodGet, path, "", "")
	if _, after := refusalOf(t, data); resp.StatusCode != http.StatusTooManyRequests || after != 10 {
		t.Errorf("a read during the flood: %d %s", resp.StatusCode, data)
	}
	if n := wire.asked("IsOnWhatsApp"); n != 2 {
		t.Errorf("a read during the flood reached WhatsApp (%d calls)", n)
	}

	clock.advance(10 * time.Second)
	flooding = false
	if resp, data := contractCall(t, server, http.MethodGet, path, "", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("a read after the flood: %d %s", resp.StatusCode, data)
	}
	flooding = true
	resp, data = contractCall(t, server, http.MethodGet, path, "", "")
	if _, after := refusalOf(t, data); after != 10 {
		t.Errorf("a flood after a read that went through waits %ds, want the ladder from its first rung (5 s, then 10 s)", after)
	}
}

// A flood the bridge meets reading people by itself is the account's: a
// consumer's read during it is refused at once, and the people it was reading
// wait for the flood to end without losing a try.
func TestAFloodTheBackgroundReaderMeetsRefusesTheConsumersReads(t *testing.T) {
	wire := &fakeWire{onWhatsApp: func([]string) ([]types.IsOnWhatsAppResponse, error) {
		return nil, errors.New("WhatsApp was asked")
	}}
	m, session, server, clock := readServer(t, wire)
	reads := 0
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		reads++
		return nil, whatsmeow.ErrIQRateOverLimit
	}
	session.profiles.running = true // the test reads, not a ticker
	m.meet(session, types.NewJID("5491100000200", types.DefaultUserServer), types.JID{})
	// two floods in a row: the second rung, 10 s, is past what a read sits out
	m.readWaiting(session)
	clock.advance(FLOOD_FIRST)
	m.readWaiting(session)

	resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/people/5491100000300", "", "")
	if code, after := refusalOf(t, data); resp.StatusCode != http.StatusTooManyRequests || code != "rate_limited" ||
		after != 10 || wire.asked("IsOnWhatsApp") != 0 {
		t.Errorf("a consumer's read during the reader's flood: %d %s, WhatsApp asked %d time(s)",
			resp.StatusCode, data, wire.asked("IsOnWhatsApp"))
	}
	m.readWaiting(session)
	if reads != 2 {
		t.Errorf("the reader read %d time(s) during its own flood", reads)
	}
	session.profiles.mu.Lock()
	waiting, tries := len(session.profiles.waiting), session.profiles.tries["5491100000200"]
	session.profiles.mu.Unlock()
	if waiting != 1 || tries != 0 {
		t.Errorf("after a flood, %d person(s) wait with %d failed tries, want 1 with none", waiting, tries)
	}
}

// A person is answered under the number WhatsApp files them under, which is the
// one their messages come from, and their profile goes on the contacts feed. A
// number with no account answers so, and nobody's profile is read for it. The
// account's own profile is answered and posted nowhere: a consumer reads it on
// hearing the profile word, and a word for that read would wake it again.
func TestAPersonIsAnsweredUnderTheNumberWhatsAppFilesThemUnder(t *testing.T) {
	written, filed := "5588900001568", "558800001568"
	wire := &fakeWire{onWhatsApp: func(phones []string) ([]types.IsOnWhatsAppResponse, error) {
		if phones[0] != "+"+written {
			return []types.IsOnWhatsAppResponse{{Query: phones[0], IsIn: false}}, nil
		}
		return []types.IsOnWhatsAppResponse{{Query: phones[0], IsIn: true,
			JID: types.NewJID(filed, types.DefaultUserServer), PhoneNumber: types.NewJID(filed, types.DefaultUserServer)}}, nil
	}}
	m, session, server, _ := readServer(t, wire)
	var asked []types.JID
	m.userInfo = func(_ context.Context, _ *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		asked = append(asked, jids...)
		infos := map[types.JID]types.UserInfo{}
		for _, jid := range jids {
			infos[jid] = types.UserInfo{Status: "hola " + jid.User}
		}
		return infos, nil
	}
	base := "/sessions/" + session.key().String() + "/people/"

	resp, data := contractCall(t, server, http.MethodGet, base+"+"+written, "", "")
	var person personAnswer
	if err := json.Unmarshal(data, &person); err != nil || resp.StatusCode != http.StatusOK || person.Address != filed ||
		!person.OnPlatform || person.Profile == nil || person.Profile.About != "hola "+filed || person.Username != nil {
		t.Fatalf("a respelled number: %d %s", resp.StatusCode, data)
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	var batch WebhookBatch
	if len(items) != 1 || json.Unmarshal(items[0].Body, &batch) != nil || len(batch.Contacts) != 1 || batch.Contacts[0].Address != filed {
		t.Errorf("the contacts feed after the read: %d item(s) %+v", len(items), batch)
	}

	resp, data = contractCall(t, server, http.MethodGet, base+"5491100000900", "", "")
	if err := json.Unmarshal(data, &person); err != nil || resp.StatusCode != http.StatusOK || person.OnPlatform ||
		person.Address != "5491100000900" || person.Profile != nil {
		t.Errorf("a number with no account: %d %s", resp.StatusCode, data)
	}
	if len(asked) != 1 {
		t.Errorf("profiles read: %v, want only %s's", asked, filed)
	}

	resp, data = contractCall(t, server, http.MethodGet, base+"self", "", "")
	if err := json.Unmarshal(data, &person); err != nil || resp.StatusCode != http.StatusOK || person.Address != session.Address ||
		person.Profile == nil || person.Profile.About != "hola "+session.Address {
		t.Errorf("the account itself: %d %s", resp.StatusCode, data)
	}
	if items := readStream(t, m.stream, session.key().String(), "", 0); len(items) != 1 {
		t.Errorf("reading the account's own profile posted %d item(s)", len(items)-1)
	}

	resp, data = contractCall(t, server, http.MethodGet, base+"@ana", "", "")
	var unsupported struct{ Code, Capability string }
	if _ = json.Unmarshal(data, &unsupported); resp.StatusCode != http.StatusNotImplemented || unsupported.Capability != "people.kinds" {
		t.Errorf("a handle: %d %s", resp.StatusCode, data)
	}
}

// A group's members carry their roles, its super-admin the creator, and no join
// date or inviter, which WhatsApp does not say; a roster WhatsApp listed only
// part of says it is not complete.
func TestMembersCarryRolesAndNoJoinDate(t *testing.T) {
	group := types.NewJID("120363000000000001", types.GroupServer)
	count := 3
	wire := &fakeWire{groupInfo: func(jid types.JID) (*types.GroupInfo, error) {
		seat := func(number string) types.GroupParticipant {
			return types.GroupParticipant{JID: types.NewJID(number, types.DefaultUserServer)}
		}
		creator, admin, member := seat("5491100000200"), seat("5491100000300"), seat(types.MetaAIJID.User)
		creator.IsSuperAdmin, creator.IsAdmin, admin.IsAdmin = true, true, true
		return &types.GroupInfo{JID: jid, GroupName: types.GroupName{Name: "Suppliers"},
			Participants: []types.GroupParticipant{creator, admin, member}, ParticipantCount: count}, nil
	}}
	_, session, server, _ := readServer(t, wire)
	path := "/sessions/" + session.key().String() + "/chats/" + group.String() + "/members"

	resp, data := contractCall(t, server, http.MethodGet, path, "", "")
	var answer struct {
		Members    []map[string]any `json:"members"`
		NextCursor *string          `json:"next_cursor"`
		Complete   bool             `json:"complete"`
		Hidden     bool             `json:"hidden"`
	}
	if err := json.Unmarshal(data, &answer); err != nil || resp.StatusCode != http.StatusOK || len(answer.Members) != 3 ||
		answer.NextCursor != nil || !answer.Complete || answer.Hidden {
		t.Fatalf("members: %d %s", resp.StatusCode, data)
	}
	for i, want := range []string{"creator", "admin", "member"} {
		member := answer.Members[i]
		if member["role"] != want {
			t.Errorf("seat %d is %v, want %s", i, member["role"], want)
		}
		for _, key := range []string{"joined_at", "invited_by", "admin"} {
			if _, says := member[key]; says {
				t.Errorf("seat %d says %s: %v", i, key, member)
			}
		}
	}

	for i, bot := range []any{nil, nil, true} {
		if answer.Members[i]["bot"] != bot {
			t.Errorf("seat %d says bot %v, want %v", i, answer.Members[i]["bot"], bot)
		}
	}

	count = 120
	_, data = contractCall(t, server, http.MethodGet, path, "", "")
	if _ = json.Unmarshal(data, &answer); answer.Complete {
		t.Errorf("3 seats listed of 120 answered complete: %s", data)
	}
}

// An unknown chat is the chat's, not the session's: a consumer that read 404
// unknown_session would think its session gone.
func TestAnUnknownChatIsUnknownChatNotUnknownSession(t *testing.T) {
	wire := &fakeWire{groupInfo: func(types.JID) (*types.GroupInfo, error) {
		return nil, fmt.Errorf("%w: %w", whatsmeow.ErrGroupNotFound, whatsmeow.ErrIQNotFound)
	}}
	_, session, server, _ := readServer(t, wire)

	resp, data := contractCall(t, server, http.MethodGet,
		"/sessions/"+session.key().String()+"/chats/120363000000000009@g.us/members", "", "")
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "unknown_chat" {
		t.Errorf("a group the account is not in: %d %s", resp.StatusCode, data)
	}
	resp, data = contractCall(t, server, http.MethodGet, "/sessions/5491100000000@other/chats/120363000000000009@g.us/members", "", "")
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "unknown_session" {
		t.Errorf("a session the bridge does not hold: %d %s", resp.StatusCode, data)
	}
}

// A picture's bytes come with its id, the thumbnail unless the large one is
// asked for. A picture the person hides from the account is no picture, not a
// refusal of WhatsApp's, which a consumer would read as the read failing.
func TestAPictureIsItsBytesOrNoPicture(t *testing.T) {
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write([]byte("jpeg " + r.URL.Path))
	}))
	defer cdn.Close()
	hidden := types.NewJID("5491100000300", types.DefaultUserServer)
	wire := &fakeWire{
		onWhatsApp: func(phones []string) ([]types.IsOnWhatsAppResponse, error) {
			jid := types.NewJID(phones[0][1:], types.DefaultUserServer)
			return []types.IsOnWhatsAppResponse{{Query: phones[0], IsIn: true, JID: jid}}, nil
		},
		picture: func(jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
			if jid == hidden {
				return nil, whatsmeow.ErrProfilePictureUnauthorized
			}
			size := "large"
			if params.Preview {
				size = "small"
			}
			return &types.ProfilePictureInfo{URL: cdn.URL + "/" + size, ID: "1734411283"}, nil
		},
	}
	_, session, server, _ := readServer(t, wire)
	base := "/sessions/" + session.key().String() + "/people/"

	resp, data := contractCall(t, server, http.MethodGet, base+"5491100000200/picture", "", "")
	if resp.StatusCode != http.StatusOK || string(data) != "jpeg /small" || resp.Header.Get("Picture-Id") != "1734411283" ||
		resp.Header.Get("Content-Type") != "image/jpeg" {
		t.Errorf("a picture: %d %q, Picture-Id %q", resp.StatusCode, data, resp.Header.Get("Picture-Id"))
	}
	if _, data := contractCall(t, server, http.MethodGet, base+"5491100000200/picture?size=large", "", ""); string(data) != "jpeg /large" {
		t.Errorf("the large picture: %q", data)
	}
	resp, data = contractCall(t, server, http.MethodGet, base+hidden.User+"/picture", "", "")
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "no_picture" {
		t.Errorf("a hidden picture: %d %s", resp.StatusCode, data)
	}
}

// A group's picture and a channel's come as a person's do: a community's is asked for as
// one, and a channel's is where its facts say, off its link or off its path on the media
// servers. One with none says no_picture, a chat the account is not in, or a channel it
// only follows, unknown_chat, and a direct chat, whose picture is its person's, invalid.
// Catches a community's picture asked for as a group's, which WhatsApp does not answer, a
// channel's that comes with no link read as none, and a group with none read as one the
// account is not in.
func TestAChatsPictureIsItsBytesOrNoPicture(t *testing.T) {
	jpeg := func(what string) []byte { return []byte("\xff\xd8\xff\xe0 " + what) }
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(jpeg(r.URL.Path))
	}))
	defer cdn.Close()
	groupID := func(user string) types.JID { return types.NewJID(user, types.GroupServer) }
	channelID := func(user string) types.JID { return types.NewJID(user, types.NewsletterServer) }
	group, community, bare, gone := groupID("120363000000000041"), groupID("120363000000000042"),
		groupID("120363000000000043"), groupID("120363000000000044")
	linked, pathed, plain, followed, none := channelID("120363400000000041"), channelID("120363400000000042"),
		channelID("120363400000000043"), channelID("120363400000000044"), channelID("120363400000000045")
	noQuery := &whatsmeow.IQError{Code: http.StatusNotFound, Text: "item-not-found"}
	wire := &fakeWire{
		groupInfo: func(jid types.JID) (*types.GroupInfo, error) {
			if jid == gone {
				return nil, fmt.Errorf("%w: %w", whatsmeow.ErrGroupNotFound, noQuery)
			}
			return &types.GroupInfo{JID: jid, GroupParent: types.GroupParent{IsParent: jid == community}}, nil
		},
		picture: func(jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
			if jid == bare || params.IsCommunity != (jid == community) {
				return nil, fmt.Errorf("%w: %w", whatsmeow.ErrProfilePictureNotSet, noQuery) // as the library says it
			}
			size := "large"
			if params.Preview {
				size = "small"
			}
			return &types.ProfilePictureInfo{URL: cdn.URL + "/" + jid.User + "/" + size, ID: "1734411283"}, nil
		},
		channel: func(jid types.JID) (*types.NewsletterMetadata, error) {
			meta := channelMeta(types.NewsletterRoleOwner)
			meta.ID = jid
			switch jid {
			case linked:
				meta.ThreadMeta.Preview = types.ProfilePictureInfo{URL: cdn.URL + "/channel/small", ID: "77"}
				meta.ThreadMeta.Picture = &types.ProfilePictureInfo{URL: cdn.URL + "/channel/large", ID: "77"}
			case pathed, followed:
				meta.ThreadMeta.Preview = types.ProfilePictureInfo{DirectPath: "/v/small", ID: "78"}
				meta.ThreadMeta.Picture = &types.ProfilePictureInfo{DirectPath: "/v/large", ID: "78"}
			case none:
				return nil, types.GraphQLErrors{{Extensions: types.GraphQLErrorExtensions{ErrorCode: http.StatusNotFound}}}
			}
			if jid == followed {
				meta.ViewerMeta.Role = types.NewsletterRoleSubscriber
			}
			return meta, nil
		},
		path: func(path string) ([]byte, error) { return jpeg(path), nil },
	}
	_, session, server, _ := readServer(t, wire)
	base := "/sessions/" + session.key().String() + "/chats/"

	for _, c := range []struct{ chat, want, id string }{
		{group.String() + "/picture", "/120363000000000041/small", "1734411283"},
		{group.String() + "/picture?size=large", "/120363000000000041/large", "1734411283"},
		{community.String() + "/picture", "/120363000000000042/small", "1734411283"},
		{linked.String() + "/picture", "/channel/small", "77"},
		{linked.String() + "/picture?size=large", "/channel/large", "77"},
		{pathed.String() + "/picture?size=small", "/v/small", "78"},
		{pathed.String() + "/picture?size=large", "/v/large", "78"},
	} {
		resp, data := contractCall(t, server, http.MethodGet, base+c.chat, "", "")
		if resp.StatusCode != http.StatusOK || string(data) != string(jpeg(c.want)) || resp.Header.Get("Picture-Id") != c.id ||
			resp.Header.Get("Content-Type") != "image/jpeg" {
			t.Errorf("%s: %d %q, Picture-Id %q", c.chat, resp.StatusCode, data, resp.Header.Get("Picture-Id"))
		}
	}
	for _, c := range []struct {
		chat   string
		status int
		code   string
	}{
		{bare.String() + "/picture", http.StatusNotFound, "no_picture"},
		{plain.String() + "/picture", http.StatusNotFound, "no_picture"},
		{plain.String() + "/picture?size=large", http.StatusNotFound, "no_picture"},
		{gone.String() + "/picture", http.StatusNotFound, "unknown_chat"},
		{followed.String() + "/picture", http.StatusNotFound, "unknown_chat"},
		{none.String() + "/picture", http.StatusNotFound, "unknown_chat"},
		{anaJID.User + "/picture", http.StatusUnprocessableEntity, "invalid"},
		{group.String() + "/picture?size=huge", http.StatusBadRequest, "bad_request"},
	} {
		resp, data := contractCall(t, server, http.MethodGet, base+c.chat, "", "")
		if code, _ := refusalOf(t, data); resp.StatusCode != c.status || code != c.code {
			t.Errorf("%s: %d %s, want %d %s", c.chat, resp.StatusCode, data, c.status, c.code)
		}
	}
}
