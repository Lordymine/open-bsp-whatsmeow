package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Whether only a group's admins may send is said wherever its other facts are: on a
// message, an edit and what comes of its history, in one chat, in the list of chats and
// in that of groups; true, or false, as WhatsApp last said. After a change it is the new
// one, and until the group is read again, or when it cannot be, nothing: never the old
// one, and never that everyone may. The group's own line says it only as it moves.
// Catches a consumer that learns it only when it changes, and one told that a group that
// refuses it is open.
func TestAGroupSaysWhetherOnlyItsAdminsMaySend(t *testing.T) {
	const field, absent = "announce", "nothing"
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprint("first ", first), func(t *testing.T) {
			m, session, mapping := intakeHarness(t)
			only := first
			info := func() *types.GroupInfo {
				return &types.GroupInfo{JID: groupID, GroupName: types.GroupName{Name: "Suppliers"}, ParticipantCount: 14,
					GroupAnnounce: types.GroupAnnounce{IsAnnounce: only}}
			}
			wire := &fakeWire{
				joined:    func() ([]*types.GroupInfo, error) { return []*types.GroupInfo{info()}, nil },
				groupInfo: func(types.JID) (*types.GroupInfo, error) { return info(), nil },
			}
			var server *httptest.Server
			serve := func() { // the bridge as it now is, its groups read whole as it connects
				m.wire = func(*Session) waWire { return wire }
				m.userInfo = func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error) {
					return nil, errors.New("no profile reads here")
				}
				server = httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
				t.Cleanup(server.Close)
			}
			says := func(what, line, want string) {
				t.Helper()
				if want == absent && strings.Contains(line, field) || want != absent && !strings.Contains(line, `announce":`+want) {
					t.Errorf("%s says %s, want %s of who may send", what, line, want)
				}
			}
			n := 0
			lines := func(when, want string) { // a message, and an edit of it
				t.Helper()
				n++
				id := fmt.Sprint("M", n)
				edit := messageFrom(anaJID, id+"E", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String(id)},
					EditedMessage: &waE2E.Message{Conversation: proto.String("chau")}}})
				edit.Info.Chat, edit.Info.IsGroup = groupID, true
				for feed, evt := range map[string]any{"messages": textIn(groupID, anaJID, id, roomAt), "edits": edit} {
					got := linesOf(t, m, session, feed, evt)
					if len(got) != 1 {
						t.Fatalf("%s: %d %s, want one", when, len(got), feed)
					}
					says(when+", one of its "+feed, got[0], want)
				}
			}
			answers := func(when, path, want string) {
				t.Helper()
				resp, data := contractCall(t, server, http.MethodGet, path, "", "")
				if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "Suppliers") {
					t.Fatalf("%s: GET %s: %d %s", when, path, resp.StatusCode, data)
				}
				says(when+", GET "+path, string(data), want)
			}
			chats := "/sessions/" + session.key().String() + "/chats"
			history := func(when, want string) {
				t.Helper()
				sync := historyOf(groupID)
				past := sync.Conversations[0].Messages[0].Message
				past.Participant = proto.String(anaJID.String())
				past.Reactions = []*waWeb.Reaction{{Key: &waCommon.MessageKey{ID: proto.String("R1"), Participant: proto.String(beaJID.String())},
					Text: proto.String("👍"), SenderTimestampMS: proto.Int64(roomAt.UnixMilli())}}
				got := linesFrom(t, m, session, "messages", func() {
					if err := m.handleHistorySync(session, &events.HistorySync{Data: sync}, HistoryAsk{}); err != nil {
						t.Fatal(err)
					}
				})
				if len(got) != 2 {
					t.Fatalf("%s: its history is %d line(s), want a message and its reaction", when, len(got))
				}
				for _, line := range got {
					says(when+", a line of its history", line, want)
				}
			}

			serve()
			lines("a group not read yet", absent)
			connect(t, m, session)
			m.readGroups(session)
			now := fmt.Sprint(only)
			lines("connected", now)
			history("connected", now)
			answers("connected", chats, now)
			answers("connected", chats+"/"+groupID.String(), now)

			only = !only
			now = fmt.Sprint(only)
			moved := linesOf(t, m, session, "rooms", &events.GroupInfo{JID: groupID, Timestamp: roomAt, Announce: &types.GroupAnnounce{IsAnnounce: only}})
			if len(moved) != 1 {
				t.Fatalf("the change is %d line(s), want one", len(moved))
			}
			says("the change", moved[0], now)
			lines("changed, and not to be read", absent) // the client has no link
			answers("changed, and not read", chats, absent)
			answers("changed", chats+"/"+groupID.String(), now) // which reads it
			lines("changed and read", now)
			answers("changed and read", chats, now)
			for _, still := range linesOf(t, m, session, "rooms", &events.GroupInfo{JID: groupID, Timestamp: roomAt, Locked: &types.GroupLocked{IsLocked: true}}) {
				says("a change of something else", still, absent)
			}

			m, session = restarted(t, m, mapping)
			serve()
			lines("restarted, and not read", absent)
			connect(t, m, session)
			m.readGroups(session)
			lines("restarted", now)
			history("restarted", now)
			answers("restarted", chats, now)
			answers("restarted", chats+"/"+groupID.String(), now)
		})
	}
}

// Who may send is a group's setting: a direct chat's lines say nothing of it, nor a
// channel's, and neither does the list. Catches a channel said to be one that everyone
// may write in.
func TestOnlyAGroupSaysWhoMaySend(t *testing.T) {
	m, session, wire, server := chatServer(t, "")
	wire.joined = func() ([]*types.GroupInfo, error) { return nil, nil }
	session.noteChannel(channelJID.String(), channelMeta(types.NewsletterRoleOwner))
	post := messageFrom(channelJID, "P1", &waE2E.Message{Conversation: proto.String("today's offer")})
	post.Info.IsFromMe = true
	got := linesOf(t, m, session, "messages", textAt(anaJID, "A1", "hola", roomAt.Add(time.Minute)), post)
	if len(got) != 2 {
		t.Fatalf("%d messages, want two: %s", len(got), got)
	}
	list := "/sessions/" + session.key().String() + "/chats"
	for _, path := range []string{list, list + "/" + anaJID.User, list + "/" + channelJID.String()} {
		resp, data := contractCall(t, server, http.MethodGet, path, "", "")
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), `"kind"`) {
			t.Fatalf("GET %s: %d %s", path, resp.StatusCode, data)
		}
		got = append(got, string(data))
	}
	for _, line := range got {
		if strings.Contains(line, "announce") {
			t.Errorf("said of who may send: %s", line)
		}
	}
}
