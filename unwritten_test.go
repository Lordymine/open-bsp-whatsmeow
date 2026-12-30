package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// libraryHarness is intakeHarness with whatsmeow itself writing to the store: hears hands
// its client what WhatsApp would, a message of Ana's encrypted for its device.
func libraryHarness(t *testing.T) (m *Manager, session *Session, written func(id, text string) (delivered func())) {
	t.Helper()
	ctx := context.Background()
	m, session, _ = intakeHarness(t)
	m.store.keys.told = m.told
	device := session.Client.Store
	if err := m.store.keys.open(ctx, device, session.OrganizationID); err != nil {
		t.Fatal(err)
	}
	pre, err := device.PreKeys.GenOnePreKey(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bundle := prekey.NewBundle(device.RegistrationID, uint32(device.ID.Device),
		optional.NewOptionalUint32(pre.KeyID), device.SignedPreKey.KeyID,
		ecc.NewDjbECPublicKey(*pre.Pub), ecc.NewDjbECPublicKey(*device.SignedPreKey.Pub), *device.SignedPreKey.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*device.IdentityKey.Pub)))

	elsewhere, _ := pullHarness(t)
	ana := whatsmeow.NewClient(linkedDevice(t, elsewhere.store, anaJID.User, 0), waLog.Noop)
	return m, session, func(id, text string) func() {
		plaintext, _ := proto.Marshal(&waE2E.Message{Conversation: proto.String(text)})
		encrypted, _, err := ana.DangerousInternals().EncryptMessageForDevice(ctx, plaintext, *device.ID, bundle, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		bundle = nil // their session is made
		return func() {
			session.Client.DangerousInternals().HandleEncryptedMessage(ctx, &waBinary.Node{Tag: "message",
				Attrs:   waBinary.Attrs{"id": id, "from": anaJID, "t": fmt.Sprint(roomAt.Unix()), "type": "text"},
				Content: []waBinary.Node{*encrypted}})
		}
	}
}

// unkept is how the store refuses whatsmeow's buffer, and what has it take it again.
var unkept = map[string][2]string{
	"a message it could not write": {
		`create trigger refuse before insert on whatsmeow_event_buffer begin select raise(abort, 'refused'); end`,
		`drop trigger refuse`},
	"a message it could not look for": {
		`alter table whatsmeow_event_buffer rename to away`,
		`alter table away rename to whatsmeow_event_buffer`},
}

func triesOf(t *testing.T, m *Manager) (tries []int) {
	t.Helper()
	result, err := m.store.DB.Query(`select tries from bridge_intake_tries order by message_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()
	for result.Next() {
		var n int
		if err := result.Scan(&n); err != nil {
			t.Fatal(err)
		}
		tries = append(tries, n)
	}
	return tries
}

// A message whatsmeow could not keep in its buffer reaches no handler and is not
// acknowledged: the session reconnects once the store takes writes again, once, and
// WhatsApp's delivery of it is written. Catches one that waits at WhatsApp for the next
// connection, days away, with a line in the log for all notice.
func TestAMessageTheLibraryCouldNotKeepIsDeliveredAgain(t *testing.T) {
	for name, store := range unkept {
		t.Run(name, func(t *testing.T) {
			m, session, written := libraryHarness(t)
			first, second := written("M1", "hola"), written("M2", "chau")
			var dials atomic.Int32
			m.redelivery = 100 * time.Millisecond
			m.connect = func(*Session) error { dials.Add(1); second(); return nil }
			first()

			if _, err := m.store.DB.Exec(store[0]); err != nil {
				t.Fatal(err)
			}
			second()
			until(t, "its try is counted", func() bool { return fmt.Sprint(triesOf(t, m)) == "[1]" })
			if ids := streamIDs(t, m.stream, session.key().String()); len(ids) != 1 {
				t.Fatalf("the stream has %v, want the first message alone", ids)
			}
			if _, err := m.store.DB.Exec(store[1]); err != nil {
				t.Fatal(err)
			}

			until(t, "it is written, and its try forgotten", func() bool {
				return len(streamIDs(t, m.stream, session.key().String())) == 2 && len(triesOf(t, m)) == 0
			})
			time.Sleep(2 * m.redelivery)
			if n := dials.Load(); n != 1 {
				t.Errorf("reconnected %d times for one recovery, want 1", n)
			}
			if ids := streamIDs(t, m.stream, session.key().String()); len(ids) != 2 || !strings.HasSuffix(ids[1], ".M2") {
				t.Errorf("the stream has %v, want each message once", ids)
			}
		})
	}
}

// Messages whatsmeow can never keep, the store taking everything else, are let go after
// INTAKE_TRIES, each with one gap in any chat, for nobody has read whose it is. WhatsApp
// was told of none, so it brings them at every connection from then on: that is no loss
// again, and no reason to reconnect, and they are written once they can be. Catches two of
// them, each in the middle of its tries as the other is let go, that have the session
// reconnect for ever, with a gap every fifth time.
func TestMessagesTheLibraryCanNeverKeepAreLetGo(t *testing.T) {
	for name, store := range unkept {
		t.Run(name, func(t *testing.T) {
			m, session, written := libraryHarness(t)
			first, second := written("M1", "hola"), written("M2", "chau")
			var dials atomic.Int32
			var both atomic.Bool
			m.redelivery = 20 * time.Millisecond
			m.connect = func(*Session) error {
				first()
				if both.Load() {
					second()
				}
				dials.Add(1)
				return nil
			}
			if _, err := m.store.DB.Exec(store[0]); err != nil {
				t.Fatal(err)
			}
			first()
			until(t, "the first was tried again", func() bool { return dials.Load() == 2 })
			both.Store(true)
			second()

			gaps := func() []StreamItem { return readStream(t, m.stream, session.key().String(), "", 0) }
			until(t, "both are let go", func() bool { return len(gaps()) == 2 })
			settled := dials.Load()
			if settled > 2*INTAKE_TRIES {
				t.Errorf("reconnected %d times for two messages", settled)
			}
			_ = m.connect(session) // the link dropped, and came back
			time.Sleep(10 * m.redelivery)
			if n := dials.Load(); n != settled+1 {
				t.Errorf("reconnected %d times more for messages let go", n-settled-1)
			}
			if n := len(gaps()); n != 2 {
				t.Errorf("%d gaps for two messages", n)
			}
			for _, item := range gaps() {
				gap := gapOf(t, item)
				if _, named := gap["chats"]; named || gap["cause"] != gapIntake || gap["count"] != 1.0 {
					t.Errorf("gap = %v, want one line lost at intake, in any chat", gap)
				}
			}

			if _, err := m.store.DB.Exec(store[1]); err != nil {
				t.Fatal(err)
			}
			_ = m.connect(session)
			if ids := streamIDs(t, m.stream, session.key().String()); len(ids) != 2 || len(triesOf(t, m)) != 0 {
				t.Errorf("once they could be kept the stream has %v, and the tries %v are left", ids, triesOf(t, m))
			}
		})
	}
}

// A message handled that WhatsApp brings again, its receipt lost, was written: the try it
// takes when whatsmeow cannot look for it is forgotten once it can. Catches a loss said,
// when the device is replaced, of a message the consumer has.
func TestATryAtAMessageHandledBeforeIsForgotten(t *testing.T) {
	m, session, written := libraryHarness(t)
	again := written("M1", "hola")
	again()
	away := unkept["a message it could not look for"]
	if _, err := m.store.DB.Exec(away[0]); err != nil {
		t.Fatal(err)
	}
	again()
	until(t, "its try is counted", func() bool { return fmt.Sprint(triesOf(t, m)) == "[1]" })
	if _, err := m.store.DB.Exec(away[1]); err != nil {
		t.Fatal(err)
	}
	again()
	if tries := triesOf(t, m); len(tries) != 0 {
		t.Errorf("a message written keeps the tries %v", tries)
	}
	if ids := streamIDs(t, m.stream, session.key().String()); len(ids) != 1 {
		t.Errorf("the stream has %v, want the message once", ids)
	}
}

// Every session hears of what whatsmeow could not write, however its device came to its
// stores: found in the clear or sealed, sealed as the bridge started, opened once the
// sealer answered, or paired. Catches one whose stores whatsmeow's own container gave,
// which tell nobody.
func TestEverySessionHearsOfItsLibrarysStore(t *testing.T) {
	eachEngine(t, testEverySessionHears)
}

func testEverySessionHears(t *testing.T, newStore func() string) {
	quiet := func(m *Manager) { m.redelivery = 0 }
	held := func(m *Manager) *Session { return m.Get(sessionKey{owner: "org", address: sealedNumber}) }
	paired := func(t *testing.T, sealer Sealer) (*Manager, *Session) {
		m, _ := startedBridge(t, newStore(), sealer, time.Hour, quiet)
		m.dial = func(_ context.Context, pending *PendingSession, _ string) (*PairingState, error) {
			return pending.state(), nil
		}
		state, err := m.CreateSession(context.Background(), SessionMapping{OrganizationID: "org", Delivery: deliveryPull}, "", HistoryAsk{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		session := m.pending[state.Pairing].Session
		pairedAs(session.Client.Store, 1)
		if err := session.Client.Store.Save(context.Background()); err != nil {
			t.Fatal(err)
		}
		m.handleEvent(session, &events.PairSuccess{ID: *session.Client.Store.ID})
		return m, session
	}
	for name, start := range map[string]func(*testing.T) (*Manager, *Session){
		"found in the clear": func(t *testing.T) (*Manager, *Session) {
			path := newStore()
			clearStore(t, path)
			m, _ := startedBridge(t, path, nil, time.Hour, quiet)
			return m, held(m)
		},
		"sealed as the bridge starts": func(t *testing.T) (*Manager, *Session) {
			path := newStore()
			clearStore(t, path)
			m, _ := startedBridge(t, path, &fileSealer{path: writeKey(t, t.TempDir(), "a")}, time.Hour, quiet)
			return m, held(m)
		},
		"found sealed": func(t *testing.T) (*Manager, *Session) {
			path, sealer := newStore(), &fileSealer{path: writeKey(t, t.TempDir(), "a")}
			pairedSealed(t, path, sealer, "org")
			m, _ := startedBridge(t, path, sealer, time.Hour, quiet)
			return m, held(m)
		},
		"opened later": func(t *testing.T) (*Manager, *Session) {
			path, sealer := newStore(), &fileSealer{path: writeKey(t, t.TempDir(), "a")}
			pairedSealed(t, path, sealer, "org")
			if err := os.Rename(sealer.path, sealer.path+".away"); err != nil {
				t.Fatal(err)
			}
			m, dials := startedBridge(t, path, sealer, 5*time.Millisecond, quiet)
			if !held(m).locked.Load() {
				t.Fatal("the session's keys opened with no key to open them")
			}
			if err := os.Rename(sealer.path+".away", sealer.path); err != nil {
				t.Fatal(err)
			}
			until(t, "its keys open", func() bool { return dials.Load() == 1 })
			return m, held(m)
		},
		"paired": func(t *testing.T) (*Manager, *Session) { return paired(t, nil) },
		"paired and sealed": func(t *testing.T) (*Manager, *Session) {
			return paired(t, &fileSealer{path: writeKey(t, t.TempDir(), "a")})
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, session := start(t)
			if _, err := m.store.DB.Exec(`alter table whatsmeow_event_buffer rename to away`); err != nil {
				t.Fatal(err)
			}
			var buffer store.EventBuffer = session.Client.Store.EventBuffer
			if _, err := buffer.GetBufferedEvent(context.Background(), [32]byte{1}); err == nil {
				t.Fatal("a table that is not there was read")
			}
			until(t, "the session has heard of it", func() bool { return fmt.Sprint(triesOf(t, m)) == "[1]" })
		})
	}
}
