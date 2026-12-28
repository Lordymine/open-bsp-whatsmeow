package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// A NUL in what WhatsApp carries reaches no consumer, and nothing is lost to it: a
// message is written with its file, what names it finds it, a vote reads back to the
// option it picked, which WhatsApp names by the hash of its words with the NUL, and a
// group is kept by its subject, bytes that are no UTF-8 in it too. Catches a message
// Postgres refuses for ever, the records of every chat unwritten for one subject, and a
// vote for an option nobody offered.
func TestANULReachesNoConsumerAndLosesNothing(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		ctx := context.Background()
		m, server := compatServer(t, openStore(t, newStore()), &Config{})
		device := linkedDevice(t, m.store, ownNumber, 1)
		session := m.register(device, &SessionMapping{DeviceJID: device.ID.String(), OrganizationID: "org", Address: ownNumber, Delivery: deliveryPull})
		m.wire = func(*Session) waWire { return &cdnWire{fakeWire: &fakeWire{}, size: 4} }

		text := textFrom("T\x001", "h\x00ola")
		text.Info.PushName = "A\x00na"
		key := &waCommon.MessageKey{ID: proto.String("T\x001"), RemoteJID: proto.String(ownNumber + "@s.whatsapp.net"), FromMe: proto.Bool(true)}
		poll := messageFrom(anaJID, "P\x001", &waE2E.Message{PollCreationMessage: &waE2E.PollCreationMessage{
			Name:    proto.String("¿Cu\x00ándo?"),
			Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("Lu\x00nes")}, {OptionName: proto.String("Martes")}},
		}})
		if err := session.Client.Store.MsgSecrets.PutMessageSecret(ctx, anaJID, anaJID, poll.Info.ID, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		picked, err := session.Client.EncryptPollVote(ctx, &poll.Info, &waE2E.PollVoteMessage{
			SelectedOptions: whatsmeow.HashPollOptions([]string{"Lu\x00nes"}),
		})
		if err != nil {
			t.Fatal(err)
		}
		vote := messageFrom(anaJID, "V1", &waE2E.Message{PollUpdateMessage: picked})
		vote.Info.Sender, vote.Info.IsFromMe = types.NewJID(ownNumber, types.DefaultUserServer), true

		handled(t, m, session, text,
			messageFrom(anaJID, "R1", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: key, Text: proto.String("👍")}}),
			messageFrom(anaJID, "E1", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: key, EditedMessage: &waE2E.Message{Conversation: proto.String("ch\x00au")}}}),
			messageFrom(anaJID, "D\x001", &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
				Mimetype: proto.String("application/pdf\x00"), FileName: proto.String("a\x00.pdf"), FileLength: proto.Uint64(4)}}),
			poll, vote,
			&events.GroupInfo{JID: largeJID, Timestamp: roomAt, Name: &types.GroupName{Name: "Provee\x00dores\xff"}})

		resp, body := contractCall(t, server, http.MethodPost, "/sessions/"+session.key().String()+"/pull", "2", "{}")
		if resp.StatusCode != http.StatusOK || strings.Contains(string(body), `\u0000`) {
			t.Fatalf("the stream answers %d %s, want no NUL in it", resp.StatusCode, body)
		}
		var answer pullAnswer
		if err := json.Unmarshal(body, &answer); err != nil {
			t.Fatal(err)
		}
		var (
			messages []WebhookMessage
			edits    []WebhookEdit
			rooms    []WebhookRoom
		)
		for _, item := range answer.Items {
			var batch WebhookBatch
			if err := json.Unmarshal(item.Body, &batch); err != nil {
				t.Fatal(err)
			}
			messages, edits, rooms = append(messages, batch.Messages...), append(edits, batch.Edits...), append(rooms, batch.Rooms...)
		}
		if len(messages) != 5 || len(edits) != 1 || len(rooms) != 1 {
			t.Fatalf("%d messages, %d edits, %d rooms in %s", len(messages), len(edits), len(rooms), body)
		}
		said, reaction, document, offered, voted := messages[0], messages[1], messages[2], messages[3], messages[4]
		if !strings.HasSuffix(said.ExternalID, ".T1") || said.Content.Text != "hola" || said.SenderName != "Ana" {
			t.Errorf("the text arrived as %+v", said)
		}
		if reaction.Content.ReMessageID != said.ExternalID || edits[0].OriginalMessageID != said.ExternalID || edits[0].Text != "chau" {
			t.Errorf("a reaction to %q and an edit %+v, want both on %q", reaction.Content.ReMessageID, edits[0], said.ExternalID)
		}
		var results PollVoteData
		_ = json.Unmarshal(voted.Content.Data, &results)
		if voted.Content.ReMessageID != offered.ExternalID || results.Question != "¿Cuándo?" || !slices.Equal(results.Selected, []string{"Lunes"}) ||
			len(results.Results) != 2 || results.Results[0].Votes != 1 {
			t.Errorf("the vote on %q reads %s, naming %q", offered.ExternalID, voted.Content.Data, voted.Content.ReMessageID)
		}
		file := document.Content.File
		if file == nil || file.URI == "" || file.MimeType != "application/pdf" || file.Name != "a.pdf" {
			t.Fatalf("the document arrived as %+v", document.Content)
		}
		resp, data := contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/"+file.URI, "2", "")
		if resp.StatusCode != http.StatusOK || len(data) != 4 || resp.Header.Get("Content-Type") != "application/pdf" ||
			resp.Header.Get("Content-Disposition") != "attachment; filename=a.pdf" {
			t.Errorf("the file answers %d with %v", resp.StatusCode, resp.Header)
		}
		if rooms[0].Name != "Proveedores\ufffd" {
			t.Errorf("the group arrived as %+v", rooms[0])
		}
		if err := m.writeChats(session); err != nil {
			t.Errorf("the chats' records are not written: %v", err)
		}
	})
}

// What is posted, and what refuses, says no NUL either, and what somebody typed that only
// looks like one is theirs. Catches a consumer on Postgres refusing a batch, and the
// session's traffic behind it, for ever.
func TestNothingPostedOrRefusedHoldsANUL(t *testing.T) {
	const typed, want = "a\x00b " + `\u0000 \` + "\x00", `ab \u0000 \`
	var got []string
	receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = append(got, string(body))
	}))
	defer receiver.Close()

	words, _ := json.Marshal(map[string]string{"message": typed})
	if err := NewOpenBSP(&Config{OpenBSPURL: receiver.URL, BridgeToken: "t"}).postJSON("/batch", words); err != nil {
		t.Fatal(err)
	}
	if err := postAnswer(context.Background(), receiver.URL, "t", pullAnswer{Items: []StreamItem{{Body: words}}}); err != nil {
		t.Fatal(err)
	}
	refusal := httptest.NewRecorder()
	writeAPIError(refusal, true, http.StatusNotFound, "", typed, nil)
	got = append(got, refusal.Body.String())

	for i, from := range []string{"a batch posted", "a stream posted", "a refusal"} {
		var answer struct {
			Message string
			Items   []struct{ Body struct{ Message string } }
		}
		if err := json.Unmarshal([]byte(got[i]), &answer); err != nil {
			t.Fatalf("%s is %s: %v", from, got[i], err)
		}
		if len(answer.Items) == 1 {
			answer.Message = answer.Items[0].Body.Message
		}
		if answer.Message != want {
			t.Errorf("%s says %q, want %q", from, answer.Message, want)
		}
	}
}

// Every text a statement is given goes to Postgres as one it takes, an address among them,
// and bytes go as they are. Catches a row refused for ever, and a key or a picture with a
// NUL in it changed.
func TestPostgresIsGivenPlainTextsAndEveryByte(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		url := newStore()
		if isSQLite(url) || !strings.HasPrefix(url, "postgres") {
			t.Skip("Postgres's alone")
		}
		db, err := postgresPool(url)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var (
			words, address string
			bytes          []byte
		)
		if err := db.QueryRow(`select $1::text, $2::text, $3::bytea`,
			"a\x00b\xff\xfe", types.JID{User: "1\x002", Server: types.DefaultUserServer}, []byte("c\x00d"),
		).Scan(&words, &address, &bytes); err != nil {
			t.Fatal(err)
		}
		if words != "ab\ufffd\ufffd" || address != "12@s.whatsapp.net" || string(bytes) != "c\x00d" {
			t.Errorf("Postgres was given %q, %q and %q", words, address, bytes)
		}
	})
}
