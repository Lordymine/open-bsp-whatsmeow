package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// linesOf has the session hear evts and answers the lines of one feed they left, each as
// the stream holds it.
func linesOf(t *testing.T, m *Manager, session *Session, feed string, evts ...any) []string {
	t.Helper()
	return linesFrom(t, m, session, feed, func() { handled(t, m, session, evts...) })
}

// linesFrom answers the lines of one feed that do left, each as the stream holds it.
func linesFrom(t *testing.T, m *Manager, session *Session, feed string, do func()) []string {
	t.Helper()
	before := ""
	if items := readStream(t, m.stream, session.key().String(), "", 0); len(items) > 0 {
		before = items[len(items)-1].Cursor
	}
	do()
	var lines []string
	for _, item := range readStream(t, m.stream, session.key().String(), before, 0) {
		var batch map[string]json.RawMessage
		if err := json.Unmarshal(item.Body, &batch); err != nil {
			t.Fatal(err)
		}
		var found []json.RawMessage
		if len(batch[feed]) > 0 {
			if err := json.Unmarshal(batch[feed], &found); err != nil {
				t.Fatal(err)
			}
		}
		for _, line := range found {
			lines = append(lines, string(line))
		}
	}
	return lines
}

// A voice note, a round video and a GIF are told from a sound and a video, whether there is
// a file to ask for or only its placeholder, and both say the size its sender declared.
// Catches a voice note a consumer shows as a song somebody shared.
func TestAFileSaysWhatItIs(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	for id, c := range map[string]struct {
		message *waE2E.Message
		kind    string
		says    string
	}{
		"VOICE": {&waE2E.Message{AudioMessage: &waE2E.AudioMessage{Mimetype: proto.String("audio/ogg"), FileLength: proto.Uint64(20480), PTT: proto.Bool(true)}}, "audio", `,"voice":true`},
		"SONG":  {&waE2E.Message{AudioMessage: &waE2E.AudioMessage{Mimetype: proto.String("audio/ogg"), FileLength: proto.Uint64(20480)}}, "audio", ""},
		"ROUND": {&waE2E.Message{PtvMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4"), FileLength: proto.Uint64(20480)}}, "video", `,"round":true`},
		"GIF":   {&waE2E.Message{VideoMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4"), FileLength: proto.Uint64(20480), GifPlayback: proto.Bool(true)}}, "video", `,"animation":true`},
		"VIDEO": {&waE2E.Message{VideoMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4"), FileLength: proto.Uint64(20480)}}, "video", ""},
	} {
		lines := linesOf(t, m, session, "messages", messageFrom(anaJID, id, c.message))
		if len(lines) != 1 || !strings.Contains(lines[0], `"kind":"`+c.kind+`"`) || !strings.Contains(lines[0], `"size":20480`+c.says+`}`) {
			t.Errorf("%s came as %s, want its file to end with %s", id, lines, c.says)
		}
		part, _ := m.buildContent(session, messageFrom(anaJID, id, c.message), false)
		file, _ := json.Marshal(part.File)
		if part.Kind != "media_placeholder" || !strings.HasSuffix(string(file), `","size":20480`+c.says+`}`) {
			t.Errorf("%s of a history is %s %s", id, part.Kind, file)
		}
	}
}

// What a bot puts over its buttons, a picture, a document or a place, comes as what it is
// with the choices on it, and an answer that names one of them presses it. Catches a
// picture lost behind its buttons.
func TestChoicesUnderAFileRideOnIt(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	yes := []*waE2E.ButtonsMessage_Button{{ButtonID: proto.String("si"), ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Sí")}}}
	reply := []*waE2E.HydratedTemplateButton{{Index: proto.Uint32(0), HydratedButton: &waE2E.HydratedTemplateButton_QuickReplyButton{
		QuickReplyButton: &waE2E.HydratedTemplateButton_HydratedQuickReplyButton{ID: proto.String("si"), DisplayText: proto.String("Sí")}}}}
	flow := &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
		Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
			{Name: proto.String("quick_reply"), ButtonParamsJSON: proto.String(`{"display_text":"Sí","id":"si"}`)}}}}
	for id, c := range map[string]struct {
		message   *waE2E.Message
		typ, kind string
		over      string // what the part keeps of what is over the buttons
		form      string
	}{
		"PICTURE": {&waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{
			Header:      &waE2E.ButtonsMessage_ImageMessage{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg")}},
			ContentText: proto.String("¿Seguimos?"), Buttons: yes}}, "file", "image", `"mime_type":"image/jpeg"`, "buttons"},
		"PAPER": {&waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
			Title:               &waE2E.TemplateMessage_HydratedFourRowTemplate_DocumentMessage{DocumentMessage: &waE2E.DocumentMessage{FileName: proto.String("tyc.pdf")}},
			HydratedContentText: proto.String("¿Seguimos?"), HydratedButtons: reply}}}, "file", "document", `"name":"tyc.pdf"`, "template"},
		"PLACE": {&waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
			Header: &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_LocationMessage{LocationMessage: &waE2E.LocationMessage{Name: proto.String("Casa")}}},
			Body:   &waE2E.InteractiveMessage_Body{Text: proto.String("¿Seguimos?")}, InteractiveMessage: flow}}, "data", "location", `"name":"Casa"`, "native_flow"},
	} {
		lines := linesOf(t, m, session, "messages", messageFrom(anaJID, id, c.message))
		var message WebhookMessage
		if len(lines) != 1 || json.Unmarshal([]byte(lines[0]), &message) != nil {
			t.Fatalf("%s left %s", id, lines)
		}
		part := message.Content
		if part.Type != c.typ || part.Kind != c.kind || part.Text != "¿Seguimos?" || !strings.Contains(lines[0], c.over) {
			t.Errorf("%s came as %s", id, lines[0])
		}
		if part.Interactive == nil || part.Interactive.Form != c.form || len(part.Interactive.Options) != 1 || part.Interactive.Options[0].ID != "si" {
			t.Errorf("%s offers %+v", id, part.Interactive)
		}
		pressed, _, err := pressFor(m.store, session, MessageContent{Type: "text", Text: "Sí", ReMessageID: message.ExternalID})
		if err != nil || pressed == nil {
			t.Errorf("an answer to %s presses nothing: %v %v", id, pressed, err)
		}
	}
}

// A button only WhatsApp's own app can follow is named by what it does, one whose fields
// do not read among them, and an answer cannot press it. Catches a bot's message that
// asks for a payment and seems to ask for nothing.
func TestAButtonThatNeedsTheAppIsNamed(t *testing.T) {
	button := func(name, params string) *waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton {
		return &waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{Name: proto.String(name), ButtonParamsJSON: proto.String(params)}
	}
	_, data := readInteractive(t, &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
		InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
			Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
				button("cta_copy", `{"display_text":"Copiar","copy_code":"X1"}`),
				button("galaxy_message", `{"flow_cta":"Completar","flow_id":"1"}`),
				button("review_and_pay", `not json`),
			},
		}},
	}})
	links, _ := json.Marshal(data.Links)
	want := `[{"title":"Copiar","action":"cta_copy"},{"title":"Completar","action":"galaxy_message"},{"title":"","action":"review_and_pay"}]`
	if string(links) != want || len(data.Options) != 0 {
		t.Errorf("the buttons came as %s and the options %+v, want %s", links, data.Options, want)
	}
}

// A status says who read or played the message: the other side, or the account on another
// of its devices; one delivered was read by nobody yet. Catches a read by the account
// taken for one by the peer, which only the author in the message's id told apart.
func TestAStatusSaysWhoReadIt(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	peer, self := types.MessageSource{Chat: anaJID, Sender: anaJID},
		types.MessageSource{Chat: anaJID, Sender: types.NewJID(ownNumber, types.DefaultUserServer), IsFromMe: true}
	inGroup := types.MessageSource{Chat: largeJID, Sender: bobJID, IsGroup: true}
	at := roomAt.Format("2006-01-02T15:04:05Z07:00")
	for _, c := range []struct {
		name   string
		source types.MessageSource
		what   types.ReceiptType
		want   string
	}{
		{"read by the other side", peer, types.ReceiptTypeRead, `"status":{"read":"` + at + `"},"by":"` + anaJID.User + `"}`},
		{"played by the other side", peer, types.ReceiptTypePlayed, `"status":{"played":"` + at + `"},"by":"` + anaJID.User + `"}`},
		{"read by the account elsewhere", self, types.ReceiptTypeReadSelf, `"status":{"read":"` + at + `"},"by":"` + ownNumber + `"}`},
		{"read in a group", inGroup, types.ReceiptTypeRead, `"status":{"read":{"` + bobJID.User + `":"` + at + `"}},"by":"` + bobJID.User + `"}`},
		{"delivered", peer, types.ReceiptTypeDelivered, `"status":{"delivered":"` + at + `"}}`},
	} {
		lines := linesOf(t, m, session, "statuses", &events.Receipt{MessageSource: c.source,
			MessageIDs: []types.MessageID{"M1"}, Timestamp: roomAt, Type: c.what})
		if len(lines) != 1 || !strings.HasSuffix(lines[0], c.want) {
			t.Errorf("%s: %s, want %s", c.name, lines, c.want)
		}
	}
}

// An edit names its chat as a message does: a group by its subject, a person as the
// account calls them, by what they call themselves until it does, and never after the
// account that made it. Catches an edit whose chat a consumer has no name for.
func TestAnEditNamesItsChat(t *testing.T) {
	m, session, _ := judgedHarness(t, "")
	session.noteGroup(&types.GroupInfo{JID: largeJID, GroupName: types.GroupName{Name: "Asado"}, ParticipantCount: 60})
	if err := session.Client.Store.Contacts.PutContactName(context.Background(), bobJID, "Bob", "Bob Díaz"); err != nil {
		t.Fatal(err)
	}
	edit := func(source types.MessageSource, pushName string) *events.Message {
		evt := messageFrom(source.Chat, "E1", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String("M0")},
			EditedMessage: &waE2E.Message{Conversation: proto.String("nuevo")}}})
		evt.Info.MessageSource, evt.Info.PushName = source, pushName
		return evt
	}
	own := types.NewJID(ownNumber, types.DefaultUserServer)
	for _, c := range []struct {
		name string
		evt  *events.Message
		want string
	}{
		{"in a group", edit(types.MessageSource{Chat: largeJID, Sender: anaJID, IsGroup: true}, "ana 🌸"), `"conversation_name":"Asado"`},
		{"by somebody in no address book", edit(types.MessageSource{Chat: anaJID, Sender: anaJID}, "ana 🌸"), `"conversation_name":"ana 🌸"`},
		{"by somebody in the address book", edit(types.MessageSource{Chat: bobJID, Sender: bobJID}, "bobby"), `"conversation_name":"Bob Díaz"`},
		{"by the account", edit(types.MessageSource{Chat: bobJID, Sender: own, IsFromMe: true}, "me"), `"conversation_name":"Bob Díaz"`},
	} {
		lines := linesOf(t, m, session, "edits", c.evt)
		if len(lines) != 1 || !strings.Contains(lines[0], c.want) {
			t.Errorf("%s: %s, want %s", c.name, lines, c.want)
		}
	}
	lines := linesOf(t, m, session, "edits", edit(types.MessageSource{Chat: types.NewJID("5491100000007", types.DefaultUserServer), Sender: own, IsFromMe: true}, "me"))
	if len(lines) != 1 || strings.Contains(lines[0], "conversation_name") {
		t.Errorf("the account's own edit to somebody with no name: %s", lines)
	}
}
