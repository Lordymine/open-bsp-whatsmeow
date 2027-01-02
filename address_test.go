package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// A user on a server of WhatsApp's that files no phone numbers: its own assistant.
var (
	assistantJID     = types.NewMetaAIJID
	assistantAddress = assistantJID.User + "@bot"
)

// Bare digits are a phone number and nothing else: each server whose user is one gives
// them, a LID gives its number's, and any other keeps its server. What is given back
// names the same person, and in an external id it is read back whole. Catches a server
// left out, whose user's id is then sent to as a phone number.
func TestBareDigitsAreAPhoneNumberAndNothingElse(t *testing.T) {
	_, session, _ := intakeHarness(t)
	mapped := types.NewJID("102030405060708", types.HiddenUserServer)
	if err := session.Client.Store.LIDs.PutLIDMapping(context.Background(), mapped, anaJID); err != nil {
		t.Fatal(err)
	}
	unmapped := types.NewJID("100000000000077", types.HiddenUserServer)
	number := func(user string) types.JID { return types.NewJID(user, types.DefaultUserServer) }
	for _, c := range []struct {
		jid, alt types.JID
		address  string
		reaches  types.JID
	}{
		{jid: anaJID, address: anaJID.User, reaches: anaJID},
		{jid: types.JID{User: anaJID.User, Device: 7, Server: types.DefaultUserServer}, address: anaJID.User, reaches: anaJID},
		{jid: types.NewJID(anaJID.User, types.LegacyUserServer), address: anaJID.User, reaches: anaJID},
		{jid: types.JID{User: anaJID.User, Device: 99, Server: types.HostedServer}, address: anaJID.User, reaches: anaJID},
		// WhatsApp's own that go by a number
		{jid: types.MetaAIJID, address: "13135550002", reaches: types.MetaAIJID},
		{jid: number("13165550064"), address: "13165550064", reaches: number("13165550064")},

		{jid: mapped, address: anaJID.User, reaches: anaJID},
		{jid: types.JID{User: mapped.User, Device: 99, Server: types.HostedLIDServer}, address: anaJID.User, reaches: anaJID},
		{jid: unmapped, alt: bobJID, address: bobJID.User, reaches: bobJID},
		{jid: types.NewJID(unmapped.User, types.HostedLIDServer), alt: bobJID, address: bobJID.User, reaches: bobJID},
		{jid: unmapped, alt: types.JID{User: bobJID.User, Device: 99, Server: types.HostedServer}, address: bobJID.User, reaches: bobJID},

		{jid: unmapped, address: "100000000000077@lid", reaches: unmapped},
		{jid: types.JID{User: unmapped.User, Device: 99, Server: types.HostedLIDServer}, address: "100000000000077@lid", reaches: unmapped},
		{jid: assistantJID, address: assistantAddress, reaches: assistantJID},
		{jid: types.JID{User: assistantJID.User, Device: 2, Server: types.BotServer}, address: assistantAddress, reaches: assistantJID},
		{jid: types.NewJID("100000000000078", types.MessengerServer), address: "100000000000078@msgr", reaches: types.NewJID("100000000000078", types.MessengerServer)},
		{jid: types.NewJID("100000000000079", types.InteropServer), address: "100000000000079@interop", reaches: types.NewJID("100000000000079", types.InteropServer)},
	} {
		address := canonicalUser(session, c.jid, c.alt)
		if address != c.address {
			t.Errorf("%s (alt %s) is %q, want %q", c.jid, c.alt, address, c.address)
			continue
		}
		if back := addressJID(address); back != c.reaches {
			t.Errorf("%q reaches %s, want %s", address, back, c.reaches)
		}
		if judged, err := session.filterChat(c.jid, c.alt, lineTraffic); err != nil || !slices.Contains(judged.refs, address) {
			t.Errorf("a rule knows the chat of %s (alt %s) as %q, and not as %q (%v)", c.jid, c.alt, judged.refs, address, err)
		}
		if _, chat, sender, id, err := parseExternalID(externalID(ownNumber, address, address, "3EB0.1")); err != nil ||
			chat != address || sender != address || id != "3EB0.1" {
			t.Errorf("an external id with %q reads back as %q, %q, %q (%v)", address, chat, sender, id, err)
		}
		if _, ok := pathChat(address); !ok {
			t.Errorf("%q, given as an address, names no chat", address)
		}
		if peer, _, err := parsePeer(address); err != nil || peer.jid != c.reaches {
			t.Errorf("%q, given as an address, names %s as a person (%v)", address, peer.jid, err)
		}
	}
	for _, nobody := range []types.JID{{}, types.ServerJID, types.NewJID("", "Ana")} {
		if address := canonicalUser(session, nobody, types.JID{}); address != "" {
			t.Errorf("%q, which names nobody, is %q", nobody, address)
		}
	}
}

// bareIn is what of a stream names the assistant without its server: each place its id
// is not followed by one.
func bareIn(items []StreamItem) (bare []string) {
	for _, item := range items {
		rest := string(item.Body)
		for {
			_, after, found := strings.Cut(rest, assistantJID.User)
			if !found {
				break
			}
			if !strings.HasPrefix(after, "@bot") {
				bare = append(bare, string(item.Body))
				break
			}
			rest = after
		}
	}
	return bare
}

// The chat of somebody with no phone number names them with their server on every line of
// it, live and from history, and in a group they speak in: an address, a reader of a
// receipt, a segment of an external id. An answer, a reaction, an edit and a receipt name
// the message they are about by the id it was posted under. Catches a path that writes
// the id alone, which a consumer would answer as a phone number.
func TestAnAddressKeepsItsServerOnEveryLine(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	key := session.key().String()

	fromPhone := messageFrom(assistantJID, "P1", &waE2E.Message{Conversation: proto.String("¿qué hora es?")})
	fromPhone.Info.Sender, fromPhone.Info.IsFromMe = ownJID, true
	answer := messageFrom(assistantJID, "A1", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text:        proto.String("las tres"),
		ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("P1"), Participant: proto.String(ownJID.String())},
	}})
	answer.Info.PushName = "Assistant"
	own := &waCommon.MessageKey{RemoteJID: proto.String(assistantJID.String()), FromMe: proto.Bool(true), ID: proto.String("A1")}
	edit := messageFrom(assistantJID, "A2", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: own, EditedMessage: &waE2E.Message{Conversation: proto.String("las tres y diez")}}})
	reaction := messageFrom(assistantJID, "P2", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
		Key:  &waCommon.MessageKey{RemoteJID: proto.String(assistantJID.String()), FromMe: proto.Bool(false), ID: proto.String("A1")},
		Text: proto.String("👍")}})
	reaction.Info.Sender, reaction.Info.IsFromMe = ownJID, true
	read := &events.Receipt{MessageSource: types.MessageSource{Chat: assistantJID, Sender: ownJID, IsFromMe: true},
		MessageIDs: []types.MessageID{"A1"}, Timestamp: roomAt, Type: types.ReceiptTypeReadSelf}
	handled(t, m, session, fromPhone, answer, edit, reaction, read)

	chat := "wmw." + ownNumber + "." + assistantAddress + "."
	sent, answered := chat+ownNumber+".P1", chat+assistantAddress+".A1"
	var posted []string
	items := readStream(t, m.stream, key, "", 0)
	for _, item := range items {
		var batch WebhookBatch
		if err := json.Unmarshal(item.Body, &batch); err != nil {
			t.Fatal(err)
		}
		for _, line := range batch.Messages {
			posted = append(posted, "message "+line.ExternalID+" of "+line.SenderAddress+" in "+line.ConversationAddress+" to "+line.Content.ReMessageID)
		}
		for _, line := range batch.Edits {
			posted = append(posted, "edit "+line.ExternalID+" of "+line.SenderAddress+" in "+line.ConversationAddress+" to "+line.OriginalMessageID)
		}
		for _, line := range batch.Statuses {
			posted = append(posted, "status in "+line.ConversationAddress+" to "+line.ExternalID)
		}
		for _, line := range batch.Contacts {
			posted = append(posted, "contact "+line.Address)
		}
	}
	want := []string{
		"message " + sent + " of " + ownNumber + " in " + assistantAddress + " to ",
		"message " + answered + " of " + assistantAddress + " in " + assistantAddress + " to " + sent,
		"contact " + assistantAddress,
		"edit " + chat + assistantAddress + ".A2 of " + assistantAddress + " in " + assistantAddress + " to " + answered,
		"message " + chat + ownNumber + ".P2 of " + ownNumber + " in " + assistantAddress + " to " + answered,
		"status in " + assistantAddress + " to " + answered,
	}
	if strings.Join(posted, "\n") != strings.Join(want, "\n") {
		t.Errorf("posted\n%s\nwant\n%s", strings.Join(posted, "\n"), strings.Join(want, "\n"))
	}

	// the other kinds of line of its chat, a group it speaks and is named in, and a call
	inGroup := textFrom("G1", "hola")
	inGroup.Info.Chat, inGroup.Info.Sender, inGroup.Info.IsGroup = largeJID, assistantJID, true
	session.noteGroup(&types.GroupInfo{JID: largeJID, ParticipantCount: 3})
	readInGroup := &events.Receipt{MessageSource: types.MessageSource{Chat: largeJID, Sender: assistantJID, IsGroup: true},
		MessageIDs: []types.MessageID{"G0"}, Timestamp: roomAt, Type: types.ReceiptTypeRead}
	handled(t, m, session, chatTraffic(assistantJID)...)
	handled(t, m, session, inGroup, readInGroup,
		&events.GroupInfo{JID: largeJID, Timestamp: roomAt, Join: []types.JID{assistantJID}},
		&events.Mute{JID: assistantJID, Timestamp: roomAt, Action: &waSyncAction.MuteAction{Muted: proto.Bool(true)}},
		&events.Blocklist{Changes: []events.BlocklistChange{{JID: assistantJID, Action: events.BlocklistChangeActionBlock}}},
		&events.CallOffer{BasicCallMeta: types.BasicCallMeta{From: assistantJID, CallCreator: assistantJID, CallID: "C1", Timestamp: roomAt}},
		&events.CallTerminate{BasicCallMeta: types.BasicCallMeta{From: assistantJID, CallCreator: assistantJID, CallID: "C1", Timestamp: roomAt}})
	if err := m.handleHistorySync(session, &events.HistorySync{Data: historyOf(assistantJID)}, HistoryAsk{}); err != nil {
		t.Fatal(err)
	}
	all := readStream(t, m.stream, key, "", 0)
	if len(all) < len(items)+len(chatTraffic(assistantJID))+7 {
		t.Errorf("%d items in all, %d before: a line is missing", len(all), len(items))
	}
	for _, body := range bareIn(all) {
		t.Errorf("a line names the assistant by its id alone: %s", body)
	}
}

// Somebody named in a message by an id with a server is named by it to the consumer, the
// text's token left as WhatsApp wrote it, and written back to WhatsApp the same.
func TestAMentionKeepsItsServer(t *testing.T) {
	_, session, _ := intakeHarness(t)
	said := &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text:        proto.String("@" + assistantJID.User + " ¿qué hora es?"),
		ContextInfo: &waE2E.ContextInfo{MentionedJID: []string{assistantJID.String()}},
	}}
	text, mentions := mentionsIn(session, said, said.GetExtendedTextMessage().GetText())
	if text != "@"+assistantJID.User+" ¿qué hora es?" || len(mentions) != 1 || mentions[0].Address != assistantAddress {
		t.Fatalf("heard %q naming %+v", text, mentions)
	}
	session.noteAddressingMode(groupID.String(), types.AddressingModeLID)
	back, jids := encodeMentions(session, groupID, MessageContent{Mentions: mentions}, text)
	if back != text || len(jids) != 1 || jids[0] != assistantJID.String() {
		t.Errorf("said back as %q naming %v", back, jids)
	}
}

// A chat with somebody who has no phone number is a chat as any other: refused, it is
// announced; it is in the list; and its address, as they write it, is what a rule watches
// or ignores it by, and what its facts and its history are asked by. Bare digits in a rule
// are a phone number there too, and match nobody else. Catches a chat the consumer hears
// from and can neither watch nor look up.
func TestAChatWithNoNumberIsWatchedAndListedByItsAddress(t *testing.T) {
	m, session, wire, server := chatServer(t, `{"revision": "a", "mode": "none", "watch": ["`+assistantJID.User+`"]}`)
	wire.joined = func() ([]*types.GroupInfo, error) { return nil, nil }
	wire.send = func(types.JID, *waE2E.Message, whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		return whatsmeow.SendResponse{ID: "ASK"}, nil
	}
	path := "/sessions/" + session.key().String()

	handled(t, m, session, textAt(assistantJID, "A1", "hola", roomAt))
	seen, cursor := seenSince(t, m, session, "")
	if len(seen) != 1 || seen[0].Address != assistantAddress || seen[0].Kind != "direct" || seen[0].Ignored {
		t.Fatalf("a refused chat was announced as %+v", seen)
	}
	if listed := listChats(t, server, session, "").Chats; len(listed) != 1 || listed[0]["address"] != assistantAddress {
		t.Errorf("the list is %v", listed)
	}
	resp, data := contractCall(t, server, http.MethodGet, path+"/chats/"+assistantAddress, "", "")
	var facts chatFacts
	if err := json.Unmarshal(data, &facts); err != nil || resp.StatusCode != http.StatusOK || facts.Address != assistantAddress || facts.Kind != "direct" {
		t.Errorf("its facts: %d %s", resp.StatusCode, data)
	}

	if resp, data := contractCall(t, server, http.MethodPut, path+"/filter", "",
		`{"revision": "b", "mode": "none", "watch": ["`+seen[0].Address+`"]}`); resp.StatusCode != http.StatusOK {
		t.Fatalf("a rule that watches it: %d %s", resp.StatusCode, data)
	}
	handled(t, m, session, textAt(assistantJID, "A2", "hola", roomAt))
	if items := readStream(t, m.stream, session.key().String(), cursor, 0); len(items) != 1 || !strings.Contains(string(items[0].Body), ".A2") {
		t.Errorf("watched, its message left %d item(s)", len(items))
	}
	if resp, data := contractCall(t, server, http.MethodPost, path+"/chats/"+assistantAddress+"/history", "2", `{"count": 10}`); resp.StatusCode != http.StatusAccepted {
		t.Errorf("its history asked for: %d %s", resp.StatusCode, data)
	}

	if resp, data := contractCall(t, server, http.MethodPut, path+"/filter", "",
		`{"revision": "c", "mode": "all", "ignore": ["`+seen[0].Address+`"]}`); resp.StatusCode != http.StatusOK {
		t.Fatalf("a rule that ignores it: %d %s", resp.StatusCode, data)
	}
	before := len(readStream(t, m.stream, session.key().String(), "", 0))
	handled(t, m, session, textAt(assistantJID, "A3", "hola", roomAt))
	if after := len(readStream(t, m.stream, session.key().String(), "", 0)); after != before {
		t.Errorf("ignored, its message left %d item(s)", after-before)
	}
}

// A person is read by the address items name them by, whatever its server: WhatsApp is
// asked nothing it cannot answer about them, so their profile is none, and their picture
// is asked for by that address. What is no person of WhatsApp's is refused as before.
func TestAPersonIsReadByAnyAddressGiven(t *testing.T) {
	m, session, wire, server := chatServer(t, "")
	m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
		t.Error("WhatsApp was asked for a profile it has no way to be asked for")
		return nil, errors.New("unknown user server")
	}
	var pictured types.JID
	wire.picture = func(jid types.JID, _ *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
		pictured = jid
		return nil, nil
	}
	if err := session.Client.Store.Contacts.PutContactName(context.Background(), assistantJID, "Assistant", "Assistant"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := session.Client.Store.Contacts.PutPushName(context.Background(), assistantJID, "Assistant"); err != nil {
		t.Fatal(err)
	}
	base := "/sessions/" + session.key().String() + "/people/"

	resp, data := contractCall(t, server, http.MethodGet, base+assistantAddress, "", "")
	var person personAnswer
	if err := json.Unmarshal(data, &person); err != nil || resp.StatusCode != http.StatusOK || person.Address != assistantAddress ||
		!person.OnPlatform || person.Name == nil || *person.Name != "Assistant" || person.Profile != nil {
		t.Errorf("a person by their address: %d %s", resp.StatusCode, data)
	}
	resp, data = contractCall(t, server, http.MethodGet, base+assistantAddress+"/picture", "", "")
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "no_picture" || pictured != assistantJID {
		t.Errorf("their picture: %d %s, asked of %s", resp.StatusCode, data, pictured)
	}
	if n := wire.asked("IsOnWhatsApp"); n != 0 {
		t.Errorf("WhatsApp was asked %d time(s) whether an address of its own is a phone number on it", n)
	}
	for _, nobody := range []string{"ana@example.com", groupID.String(), "status@broadcast", "Ana"} {
		if resp, data := contractCall(t, server, http.MethodGet, base+nobody, "", ""); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s as a person: %d %s", nobody, resp.StatusCode, data)
		}
	}
}

// A message to an address with its server goes there, WhatsApp not asked whether it is a
// phone number on it, and is answered with the id its chat's items have. A group's id is
// the one it always was. An answer to what they said quotes them by their address.
// Catches an answer to WhatsApp's own assistant refused as a number that does not exist.
func TestASendReachesAnAddressWithItsServer(t *testing.T) {
	m, session, wire, server := chatServer(t, "")
	var (
		mu     sync.Mutex
		to     types.JID
		quoted string
	)
	wire.onWhatsApp = func([]string) ([]types.IsOnWhatsAppResponse, error) { return nil, nil }
	wire.send = func(jid types.JID, message *waE2E.Message, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		to, quoted = jid, message.GetExtendedTextMessage().GetContextInfo().GetParticipant()
		return whatsmeow.SendResponse{ID: "S1"}, nil
	}
	handled(t, m, session, textAt(assistantJID, "A1", "hola", roomAt))
	var heard WebhookBatch
	if err := json.Unmarshal(readStream(t, m.stream, session.key().String(), "", 0)[0].Body, &heard); err != nil {
		t.Fatal(err)
	}
	said := heard.Messages[0]

	for _, c := range []struct{ address, re, segment string }{
		{said.ConversationAddress, said.ExternalID, assistantAddress},
		{groupID.String(), "", groupID.User},
	} {
		body, _ := json.Marshal(map[string]any{"type": "message", "record": map[string]any{
			"conversation_address": c.address, "content": map[string]any{"type": "text", "text": "gracias", "re_message_id": c.re}}})
		resp, data := dispatchCall(t, server, "/sessions/"+session.key().String()+"/dispatch", "2", "", string(body))
		var answer map[string]any
		if err := json.Unmarshal(data, &answer); err != nil || resp.StatusCode != http.StatusOK ||
			answer["external_id"] != "wmw."+ownNumber+"."+c.segment+"."+ownNumber+".S1" || answer["conversation_address"] != nil {
			t.Errorf("a send to %s: %d %s", c.address, resp.StatusCode, data)
		}
		mu.Lock()
		if to.String() != addressJID(c.address).String() {
			t.Errorf("a send to %s went to %s", c.address, to)
		}
		if c.re != "" && quoted != assistantJID.String() {
			t.Errorf("an answer to %s quotes %q", c.re, quoted)
		}
		mu.Unlock()
	}
	if n := wire.asked("IsOnWhatsApp"); n != 0 {
		t.Errorf("WhatsApp was asked %d time(s) whether an address of its own is a phone number on it", n)
	}
}

// Somebody met on a device their provider hosts is asked about by who they are: WhatsApp
// answers of a number and of a LID, and of no server of devices. Catches a business whose
// profile is never read.
func TestSomebodyMetOnAHostedDeviceIsReadByWhoTheyAre(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	lid := types.NewJID("100000000000077", types.HiddenUserServer)
	for _, c := range []struct{ jid, alt, read types.JID }{
		{jid: types.JID{User: anaJID.User, Device: 99, Server: types.HostedServer}, read: anaJID},
		{jid: types.JID{User: lid.User, Device: 99, Server: types.HostedLIDServer}, read: lid},
		{jid: types.NewJID("100000000000078", types.HiddenUserServer), alt: types.JID{User: bobJID.User, Device: 99, Server: types.HostedServer}, read: bobJID},
	} {
		m.meet(session, c.jid, c.alt)
		session.profiles.mu.Lock()
		waiting := session.profiles.waiting
		if len(waiting) == 0 || waiting[len(waiting)-1].jid != c.read {
			t.Errorf("%s (alt %s) waits to be read as %+v, want %s", c.jid, c.alt, waiting, c.read)
		}
		session.profiles.mu.Unlock()
	}
}

// Somebody WhatsApp cannot be asked about does not hold the profiles of the others met
// with them: the read is of the others, and theirs come at the first one. Catches the
// whole batch failing for one, which is what whatsmeow answers.
func TestOneWithNoProfileToReadDoesNotHoldTheOthers(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	var asked []types.JID
	m.userInfo = func(ctx context.Context, session *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		asked = append(asked, jids...)
		// no link: what whatsmeow refuses before it needs one, it refuses for good
		if _, err := session.Client.GetUserInfo(ctx, jids); err == nil || strings.Contains(err.Error(), "unknown user server") {
			return nil, err
		}
		infos := map[types.JID]types.UserInfo{}
		for _, jid := range jids {
			infos[jid] = types.UserInfo{Status: "hola"}
		}
		return infos, nil
	}
	handled(t, m, session, textAt(assistantJID, "A1", "hola", roomAt), textAt(anaJID, "B1", "hola", roomAt),
		&events.Picture{JID: assistantJID, Timestamp: roomAt})
	m.readWaiting(session)

	if len(asked) != 1 || asked[0] != anaJID {
		t.Errorf("WhatsApp was asked of %v, want Ana alone", asked)
	}
	if read, err := m.store.ProfileRead(context.Background(), session.key().String(), anaJID.User); err != nil || !read {
		t.Errorf("Ana's profile was not read (%v)", err)
	}
	session.profiles.mu.Lock()
	defer session.profiles.mu.Unlock()
	if len(session.profiles.waiting) != 0 {
		t.Errorf("%+v wait for another read", session.profiles.waiting)
	}
}
