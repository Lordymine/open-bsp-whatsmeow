package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// sealedPairing is owner's pairing of sealedNumber as device n on a running bridge,
// up to WhatsApp's word that it paired, which is the test's to give: its device in
// the session store, sealed as the bridge seals.
func sealedPairing(t *testing.T, m *Manager, owner string, n uint16, rule *filterRule) *Session {
	t.Helper()
	device := m.store.NewDevice(owner)
	pairedAs(device, n)
	if err := device.Save(context.Background()); err != nil {
		t.Fatalf("Save: %v", err)
	}
	session := &Session{
		Client:         newClient(device, waLog.Noop),
		OrganizationID: owner,
		how:            delivery{receiver: m.stream},
		firstRule:      rule,
	}
	session.Pending = &PendingSession{ID: "p", Session: session, createdAt: time.Now(), status: "pending"}
	return session
}

// A pairing the store will not take fails, and says so: nobody hears connected, and
// the session its owner had goes on as it was, its mapping, its rule and its device
// with it, now and after a restart. Once the store takes it, a pairing replaces that
// one. The device of the refused one is unlinked, and does not stay in the store.
// Catches the old session's mapping dropped before the new one's was written, and the
// failure only logged: the consumer heard connected, and the next start had neither
// session.
func TestAPairingTheStoreRefusesLeavesTheSessionItsOwnerHad(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "bridge.db")
	sealer := &fileSealer{path: writeKey(t, dir, "a")}
	keys := pairedSealed(t, path, sealer, "org")
	m, _ := startedBridge(t, path, sealer, time.Hour)
	m.ackedRetry = []time.Duration{time.Millisecond}
	logsOut(m)
	key := sessionKey{owner: "org", address: sealedNumber}
	old := m.Get(key)
	if err := m.store.SaveFilter(ctx, key.String(), ruleOf(t, `{"revision": "r1", "mode": "none"}`), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_sessions
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}

	refused := sealedPairing(t, m, "org", 2, ruleOf(t, `{"revision": "r2", "mode": "all"}`))
	if !m.mayLink(refused.Pending, *refused.Client.Store.ID) {
		t.Fatal("a code scanned in time links no device")
	}
	m.handleEvent(refused, &events.PairSuccess{ID: *refused.Client.Store.ID})
	m.handleEvent(refused, &events.Connected{}) // its device's own connection comes all the same
	if state := refused.Pending.state(); state.Status != "error" || state.Reason != pairRejected || state.Error == "" {
		t.Errorf("a pairing the store refused is %+v", state)
	}
	if m.Get(key) != old || old.retired.Load() {
		t.Error("a pairing that was not saved took the session's place")
	}
	if got := wordsOf(t, m.stream, key.String()); len(got) != 0 {
		t.Errorf("the consumer heard %v of a pairing that was not saved", got)
	}
	if got := storedRevision(t, m.store, key.String()); got != "r1" {
		t.Errorf("the session's rule is %q, want r1", got)
	}

	for deadline := time.Now().Add(5 * time.Second); len(rows(t, m, "whatsmeow_device")) != 1; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the device whose pairing was refused stays linked, and in the store")
		}
	}

	again, dials := startedBridge(t, path, sealer, time.Hour)
	if held := again.Get(key); held == nil || held.DeviceJID != old.DeviceJID || dials.Load() != 1 {
		t.Fatalf("a restart holds %+v, want the session of before", held)
	} else if !reflect.DeepEqual(keysOf(held.Client.Store), keys) {
		t.Error("the session came back with other keys")
	}

	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	taken := sealedPairing(t, m, "org", 3, nil)
	m.handleEvent(taken, &events.PairSuccess{ID: *taken.Client.Store.ID})
	if m.Get(key) != taken || taken.Pending.state().Status != "paired" {
		t.Error("the store takes pairings again and this one did not replace the session")
	}
	if mapped := rows(t, m, "bridge_sessions"); len(mapped) != 1 || mapped[0][0] != taken.DeviceJID {
		t.Errorf("the mappings are %v, want the new pairing's alone", mapped)
	}
}

// scanned is a pairing acme asked for whose code the phone has scanned, up to what
// whatsmeow asks before it tells WhatsApp the device is linked, and its answer.
func scanned(t *testing.T, m *Manager, server *httptest.Server, before func(*PendingSession)) (*PendingSession, bool) {
	t.Helper()
	resp, data := contractCall(t, server, http.MethodPost, "/sessions", "2", `{"owner": "acme", "delivery": "pull"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pairing: %d %s", resp.StatusCode, data)
	}
	pending := pendingOf(t, m, data)
	if before != nil {
		before(pending)
	}
	pairedAs(pending.Session.Client.Store, 4)
	return pending, pending.Session.Client.PrePairCallback(*pending.Session.Client.Store.ID, "android", "")
}

// late has a pairing's 10 minutes over.
func late(pending *PendingSession) {
	pending.mu.Lock()
	defer pending.mu.Unlock()
	pending.createdAt = time.Now().Add(-pendingTTL - time.Second)
}

// A pairing that said it failed is over: a code scanned after it links no device, and it
// does not turn out paired. Catches an error that became a session its consumer had
// given up on, and the phone listing a device nobody reads.
func TestACodeScannedTooLateLinksNoDevice(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	for name, end := range map[string]func(*PendingSession){
		"10 minutes passed":  late,
		"the codes ran out":  func(p *PendingSession) { p.fail(pairTimeout, "timeout") },
		"WhatsApp closed it": func(p *PendingSession) { m.handleEvent(p.Session, &events.Disconnected{}) },
	} {
		pending, links := scanned(t, m, server, end)
		if state := pending.state(); links || state.Status != "error" || state.Reason != pairTimeout {
			t.Errorf("%s: the device is linked: %v, and the pairing is %+v", name, links, state)
		}
	}
}

// A code scanned in time counts, however long its device takes to be linked: no clock
// ends the pairing meanwhile, its codes', its socket's or its own. Catches a pairing
// that said timeout of a device the phone was linking. One that fails all the same says
// what failed.
func TestACodeScannedInTimeCounts(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	for _, linked := range []bool{true, false} {
		pending, links := scanned(t, m, server, nil)
		if !links {
			t.Fatal("a code scanned in time links no device")
		}
		late(pending)
		pending.fail(pairTimeout, "timeout")
		m.handleEvent(pending.Session, &events.Disconnected{})
		if state := pending.state(); state.Status != "pending" {
			t.Errorf("while its device is being linked the pairing is %+v", state)
		}
		if !linked {
			m.handleEvent(pending.Session, &events.PairError{Error: errors.New("no socket")})
			if state := pending.state(); state.Status != "error" || state.Reason != pairRejected || !strings.Contains(state.Error, "no socket") {
				t.Errorf("a device that was not linked after all leaves the pairing %+v", state)
			}
			continue
		}
		m.handleEvent(pending.Session, &events.PairSuccess{ID: *pending.Session.Client.Store.ID})
		if state := pending.state(); state.Status != "paired" || state.Address != sealedNumber {
			t.Errorf("the pairing is %+v, want paired", state)
		}
		if left := rows(t, m, "bridge_unheld"); len(left) != 0 {
			t.Errorf("a session's device is one to log out: %v", left)
		}
	}
}

// A bridge that stops links no other device, and one it was linking is a session before
// the store is let go: saved, and closed with the rest. Catches a stop between the scan
// and the save, after which the phone listed a device the next start knew nothing of.
func TestAStopWaitsForTheDeviceBeingLinked(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	pending, links := scanned(t, m, server, nil)
	if !links {
		t.Fatal("a code scanned in time links no device")
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		m.Stop()
	}()
	select {
	case <-stopped:
		t.Fatal("the bridge stopped with a device half linked")
	case <-time.After(100 * time.Millisecond):
	}
	if _, links := scanned(t, m, server, nil); links {
		t.Error("a bridge that is stopping links another device")
	}

	m.handleEvent(pending.Session, &events.PairSuccess{ID: *pending.Session.Client.Store.ID})
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the bridge does not stop once the device is linked")
	}
	if mapped := rows(t, m, "bridge_sessions"); len(mapped) != 1 || mapped[0][0] != pending.Session.DeviceJID {
		t.Errorf("the sessions saved are %v, want the one just paired", mapped)
	}
}

// logsOut has WhatsApp log out each device m asks it to, which drops it from the store,
// and answers what was asked, a JID each.
func logsOut(m *Manager) func() []string {
	var mu sync.Mutex
	var asked []string
	m.unlinkWait = time.Millisecond // nothing here connects
	m.wire = func(session *Session) waWire {
		return &fakeWire{logout: func() error {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, session.Client.Store.ID.String())
			return session.Client.Store.Delete(context.Background())
		}}
	}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string{}, asked...)
	}
}

// A device no session holds is logged out by the next start when its process did not:
// one whose pairing the store refused or a kill cut between the scan and the save, and
// one a new pairing replaced. The session its owner has goes on. Catches the phone
// listing for good a device nobody reads, and the logout of one the bridge did not
// leave: another program's, or one a session holds.
func TestTheNextStartLogsOutWhatNoSessionHolds(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		ctx := context.Background()
		sealer := &fileSealer{path: writeKey(t, t.TempDir(), "a")}
		path := newStore()
		pairedSealed(t, path, sealer, "org") // device 1
		unreached := func(m *Manager) { m.unlinkWait = time.Millisecond }
		m, _ := startedBridge(t, path, sealer, time.Hour, unreached)
		m.ackedRetry = []time.Duration{}

		replaces := sealedPairing(t, m, "org", 2, nil)
		m.handleEvent(replaces, &events.PairSuccess{ID: *replaces.Client.Store.ID})
		cut := sealedPairing(t, m, "org", 3, nil)
		if !m.mayLink(cut.Pending, *cut.Client.Store.ID) {
			t.Fatal("a code scanned in time links no device")
		}
		linkedDevice(t, m.store, ownNumber, 7) // of no pairing here
		m.unlinking.Wait()
		if left := rows(t, m, "whatsmeow_device"); len(left) != 4 {
			t.Fatalf("the store holds %d devices, want the 4 no logout reached", len(left))
		}

		// under a sealer that does not open them they are left for later
		m, _ = startedBridge(t, path, &fileSealer{path: writeKey(t, t.TempDir(), "b")}, time.Hour, unreached)
		m.unlinking.Wait()
		if left := rows(t, m, "whatsmeow_device"); len(left) != 4 {
			t.Fatalf("the store holds %d devices, want the 4 whose keys do not open", len(left))
		}

		// v0.4.1 paired the number meanwhile, and was given a JID that was to be logged out
		if err := markUnheldOn(ctx, m.store.DB, replaces.DeviceJID, "org"); err != nil {
			t.Fatal(err)
		}
		var asked func() []string
		m, dials := startedBridge(t, path, sealer, time.Hour, func(m *Manager) { asked = logsOut(m) })
		m.unlinking.Wait()
		got := asked()
		sort.Strings(got)
		if want := []string{sealedNumber + ":1@s.whatsapp.net", sealedNumber + ":3@s.whatsapp.net"}; !reflect.DeepEqual(got, want) {
			t.Errorf("logged out %v, want %v", got, want)
		}
		held := m.Get(sessionKey{owner: "org", address: sealedNumber})
		if held == nil || held.DeviceJID != replaces.DeviceJID || dials.Load() != 3 {
			t.Errorf("the session held is %+v, after %d dials", held, dials.Load())
		}
		if unheld, err := m.store.Unheld(ctx); err != nil || len(unheld) != 0 {
			t.Errorf("still to log out: %v (%v)", unheld, err)
		}
	})
}

// A bridge that starts while another one pairs, as two may on Postgres, finds the device
// before its session is saved. It logs out none that has a session by then, and one it is
// logging out is no pairing's any more. Catches the logout of a device just paired, and a
// pairing that says paired for one that is gone.
func TestADevicePairedMeanwhileIsNotLoggedOut(t *testing.T) {
	for _, first := range []string{"the pairing", "the logout"} {
		t.Run(first+" is first", func(t *testing.T) {
			eachEngine(t, func(t *testing.T, newStore func() string) {
				sealer := &fileSealer{path: writeKey(t, t.TempDir(), "a")}
				path := newStore()
				pairs, _ := startedBridge(t, path, sealer, time.Hour, func(m *Manager) { logsOut(m) })
				pairs.ackedRetry = []time.Duration{}
				pairing := sealedPairing(t, pairs, "org", 1, nil)
				device := *pairing.Client.Store.ID
				if !pairs.mayLink(pairing.Pending, device) {
					t.Fatal("a code scanned in time links no device")
				}
				saved := func() { pairs.handleEvent(pairing, &events.PairSuccess{ID: device}) }

				var asked func() []string
				starts, _ := startedBridge(t, path, sealer, time.Hour, func(m *Manager) {
					asked = logsOut(m)
					if first == "the pairing" {
						m.connect = func(*Session) error { saved(); return nil }
						return
					}
					wire := m.wire
					m.wire = func(session *Session) waWire { saved(); return wire(session) }
				})
				starts.unlinking.Wait()
				pairs.unlinking.Wait()

				state := pairing.Pending.state()
				sessions, devices := len(rows(t, pairs, "bridge_sessions")), len(rows(t, pairs, "whatsmeow_device"))
				if first == "the pairing" {
					if state.Status != "paired" || len(asked()) != 0 || sessions != 1 || devices != 1 {
						t.Errorf("the pairing is %+v, with %v logged out, %d session(s) and %d device(s)", state, asked(), sessions, devices)
					}
					return
				}
				if state.Status != "error" || state.Reason != pairRejected || len(asked()) != 1 || sessions != 0 || devices != 0 {
					t.Errorf("the pairing is %+v, with %v logged out, %d session(s) and %d device(s)", state, asked(), sessions, devices)
				}
			})
		})
	}
}

// A device is written down before it is linked, or it is not: a store that cannot take
// it would not take its session. Catches one linked with nothing to say whose it is.
func TestADeviceThatCannotBeWrittenDownIsNotLinked(t *testing.T) {
	m, server := compatServer(t, openStore(t, filepath.Join(t.TempDir(), "bridge.db")), &Config{})
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_unheld
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	pending, links := scanned(t, m, server, nil)
	if state := pending.state(); links || state.Status != "error" || state.Reason != pairRejected || state.Error != pairNotSaved {
		t.Errorf("the device is linked: %v, and the pairing is %+v", links, state)
	}
	m.linking.Wait() // a stop has nothing to wait for
}

// A bridge that stops lets a device it is logging out go first: one whose pairing could
// not be saved, or the one a new pairing replaced. Catches the logout the end of the
// process cut, and the phone listing a device no session holds.
func TestAStopWaitsForALogout(t *testing.T) {
	for _, saved := range []bool{false, true} {
		m, _ := pullHarness(t)
		logsOut(m)
		answers := m.wire
		m.wire = func(session *Session) waWire {
			time.Sleep(300 * time.Millisecond) // WhatsApp takes its time
			return answers(session)
		}
		m.ackedRetry = []time.Duration{}
		held := heldSession(t, m, "org", sealedNumber, 1)
		device := linkedDevice(t, m.store, sealedNumber, 2)
		stays := device.ID.String()
		if !saved {
			stays = held.DeviceJID
			if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_sessions
				begin select raise(abort, 'refused'); end`); err != nil {
				t.Fatal(err)
			}
		}
		session := &Session{Client: newClient(device, waLog.Noop), OrganizationID: "org", how: delivery{receiver: m.stream}}
		if err := markUnheldOn(context.Background(), m.store.DB, device.ID.String(), "org"); err != nil { // as mayLink does
			t.Fatal(err)
		}
		m.handleEvent(session, &events.PairSuccess{ID: *device.ID})
		m.Stop()
		if left := rows(t, m, "whatsmeow_device"); len(left) != 1 || left[0][0] != stays {
			t.Errorf("saved %v: a stop leaves %d devices, want %s alone", saved, len(left), stays)
		}
	}
}

// A pairing whose write landed is the session's though its answer was lost, whether the
// store answers again at once or once the pairing is tried no more, and whether the write
// lands before its answer is lost, after, or once it is tried no more: its device is the
// session's in the bridge that linked it, and so is the rule it named, whoever read the one
// before meanwhile; the device before is logged out there and then, and the stream says
// `connected` once. Catches a device logged out as one that could not be saved, which was
// the store's session by then: the next start had neither. Runs with TEST_POSTGRES_URL.
func TestAPairingThatLandedIsTheSessions(t *testing.T) {
	if os.Getenv(testPostgresEnv) == "" {
		t.Skip(testPostgresEnv + " is unset")
	}
	const keeps, once = "insert into bridge_sessions", time.Millisecond
	for what, how := range map[string]struct {
		again []time.Duration
		lost  func(*pooler)
	}{
		"answered at once":  {[]time.Duration{once}, func(p *pooler) { p.loses(keeps, 0) }},
		"answered too late": {[]time.Duration{once}, func(p *pooler) { p.loses(keeps, 500*time.Millisecond) }},
		"landing late":      {[]time.Duration{once}, func(p *pooler) { p.delays(keeps, 500*time.Millisecond) }},
		"landing too late":  {[]time.Duration{}, func(p *pooler) { p.delays(keeps, 500*time.Millisecond) }},
	} {
		t.Run(what, func(t *testing.T) {
			dsn, key := freshDatabase(t, os.Getenv(testPostgresEnv)), sessionKey{owner: "org", address: sealedNumber}
			pairedSealed(t, dsn, nil, "org")
			pooler := newPooler(t, dsn)
			m, _ := startedBridge(t, pooler.dsn, nil, time.Hour)
			m.ackedRetry = how.again
			asked, before := logsOut(m), m.Get(key).DeviceJID
			if err := m.store.SaveFilter(context.Background(), key.String(), ruleOf(t, `{"revision":"before","mode":"all"}`), nil); err != nil {
				t.Fatal(err)
			}
			session := sealedPairing(t, m, "org", 2, ruleOf(t, `{"revision":"named","mode":"none"}`))
			device := session.Client.Store.ID
			if !m.mayLink(session.Pending, *device) {
				t.Fatal("a code scanned in time links no device")
			}
			reading, enough := context.WithCancel(context.Background())
			var readers sync.WaitGroup
			readers.Go(func() {
				for ; reading.Err() == nil; time.Sleep(5 * time.Millisecond) {
					_, _ = m.store.Filter(reading, key.String())
				}
			})
			how.lost(pooler)
			m.handleEvent(session, &events.PairSuccess{ID: *device})
			<-pooler.lost
			enough()
			readers.Wait()
			m.unlinking.Wait()
			if state := session.Pending.state(); state.Status != "paired" || m.Get(key) != session {
				t.Errorf("the pairing is %+v, and the bridge holds %+v", state, m.Get(key))
			}
			if rule, err := m.store.Filter(context.Background(), key.String()); err != nil || rule == nil || rule.Revision != "named" {
				t.Errorf("the session is judged by %+v (%v), want the rule the pairing named", rule, err)
			}
			if got := asked(); !reflect.DeepEqual(got, []string{before}) {
				t.Errorf("logged out %v, want %s alone", got, before)
			}
			if got := wordsOf(t, m.stream, key.String()); !reflect.DeepEqual(got, []string{"connected/org"}) {
				t.Errorf("the stream says %v, want connected once", got)
			}
			next, _ := startedBridge(t, dsn, nil, time.Hour)
			if again := next.Get(key); again == nil || again.DeviceJID != device.String() {
				t.Errorf("the next start holds %+v, want the device %s", again, device)
			}
		})
	}
}

// A bridge that stops before the store says whether it has a pairing leaves its device to
// the next start, which goes by what it finds: a session, or a device to log out. Until then
// the pairing is pending, with nothing to show, and what the device hears is WhatsApp's to
// deliver again. Catches a stop that waits for the store, one that logs out a device it may
// have the session of, a person shown the code they scanned, and a message said to be
// received that nobody wrote.
func TestAStopLeavesAPairingTheStoreSaysNothingOf(t *testing.T) {
	m, _ := pullHarness(t)
	m.ackedRetry = []time.Duration{}
	asked := logsOut(m)
	session := sealedPairing(t, m, "org", 2, nil)
	session.Pending.qrCode, session.Pending.pairingCode = "2@made-up", "MADE-UP1"
	if state := session.Pending.state(); state.QRCode == "" || state.PairingCode == "" {
		t.Errorf("before its code is scanned, the pairing is %+v", state)
	}
	if !m.mayLink(session.Pending, *session.Client.Store.ID) {
		t.Fatal("a code scanned in time links no device")
	}
	if _, err := m.store.DB.Exec(`alter table bridge_unheld rename to bridge_unheld_away`); err != nil {
		t.Fatal(err)
	}
	var paired sync.WaitGroup
	paired.Go(func() { m.handleEvent(session, &events.PairSuccess{ID: *session.Client.Store.ID}) })
	time.Sleep(50 * time.Millisecond)
	if state := session.Pending.state(); state.Status != "pending" || state.QRCode != "" || state.PairingCode != "" {
		t.Errorf("while the store does not say, the pairing is %+v", state)
	}
	paired.Go(func() {
		if m.handleEvent(session, textFrom("M1", "hola")) {
			t.Error("the message heard meanwhile is said to be received, and is written nowhere")
		}
	})
	time.Sleep(50 * time.Millisecond)
	m.Stop()
	paired.Wait()
	if got := asked(); len(got) != 0 {
		t.Errorf("logged out %v, which the store may have the session of", got)
	}
	if _, err := m.store.DB.Exec(`alter table bridge_unheld_away rename to bridge_unheld`); err != nil {
		t.Fatal(err)
	}
	if left := rows(t, m, "bridge_unheld"); len(left) != 1 {
		t.Errorf("the next start is left %d devices to log out, want the one", len(left))
	}
}

// A store that refuses a pairing for a moment is asked again. Nothing is said while
// it does; connected is said once, when the session is saved, and a message that came
// meanwhile waits for it and is the session's. Catches connected said of a session the
// next start would not find, and the message dropped as heard by one still pairing.
func TestAPairingIsConnectedOnceItIsSaved(t *testing.T) {
	m, held := pullHarness(t)
	m.ackedRetry = []time.Duration{200 * time.Millisecond, 200 * time.Millisecond, 200 * time.Millisecond}
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_sessions
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	device := linkedDevice(t, m.store, held.Address, 2)
	id := *device.ID
	session := &Session{Client: newClient(device, waLog.Noop), OrganizationID: "acme", how: delivery{receiver: m.stream}}
	key := sessionKey{owner: "acme", address: held.Address}.String()

	paired, heard := make(chan struct{}), make(chan bool)
	go func() {
		defer close(paired)
		m.handleEvent(session, &events.PairSuccess{ID: id})
	}()
	time.Sleep(50 * time.Millisecond)
	go func() { heard <- m.handleEvent(session, textFrom("M1", "hola")) }()
	time.Sleep(50 * time.Millisecond)
	if got := wordsOf(t, m.stream, key); len(got) != 0 {
		t.Errorf("the consumer heard %v of a pairing the store does not hold", got)
	}
	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	<-paired
	if !<-heard {
		t.Error("the message heard while the pairing was being saved was not handled")
	}
	m.completePairing(session, id) // the connection after it asks the same
	if got := wordsOf(t, m.stream, key); !reflect.DeepEqual(got, []string{"connected/acme", "batch"}) {
		t.Errorf("the stream holds %v, want connected once and the message heard while pairing", got)
	}
	if mapping, err := m.store.GetMapping(context.Background(), id.String()); err != nil || mapping == nil {
		t.Errorf("connected was said of a session the store does not hold (%v)", err)
	}
}

// WhatsApp may give a pairing the JID of the device it replaces, once that one is
// gone: unlinked on the phone while the bridge was down, say. The store then holds the
// new device alone, its keys, its registration and none of the old one's Signal rows,
// and nothing the old client still does takes it: not its logout, nor the save and the
// delete whatsmeow makes of a device by its JID. A restart opens the new one's keys.
// Catches the row that kept the old keys (sqlstore's upsert writes over none), the new
// keys never sealed since the JID was, and the replaced device's logout, which named
// and deleted the one that replaced it.
func TestAPairingUnderTheJIDItReplacesIsKept(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		sealer := &fileSealer{path: writeKey(t, t.TempDir(), "a")}
		other := &fileSealer{path: writeKey(t, t.TempDir(), "b")}
		kms := fakeKMSSealer(newFakeKMS())
		for _, tc := range []struct {
			name           string
			paired, starts Sealer
		}{
			{"sealed", sealer, sealer},
			{"sealed by a KMS", kms, kms},
			{"in the clear", nil, nil},
			{"the old one locked", other, sealer},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				path := newStore()
				before := pairedSealed(t, path, tc.paired, "org") // device 1, with Signal rows
				m, _ := startedBridge(t, path, tc.starts, time.Hour)
				log := saidLog{Logger: waLog.Noop, mu: &sync.Mutex{}, said: &strings.Builder{}}
				m.log = log
				key := sessionKey{owner: "org", address: sealedNumber}
				old := m.Get(key)

				paired := sealedPairing(t, m, "org", 1, nil)
				device := paired.Client.Store
				keys, registration := keysOf(device), device.RegistrationID
				if reflect.DeepEqual(keys, before) {
					t.Fatal("the two pairings share their keys")
				}
				if left := rows(t, m, "whatsmeow_identity_keys"); len(left) != 0 {
					t.Errorf("the new device starts with the old one's Signal rows: %v", left)
				}
				withSignalRows(t, device)
				m.handleEvent(paired, &events.PairSuccess{ID: *device.ID})
				if m.Get(key) != paired {
					t.Fatal("the pairing did not take the session's place")
				}
				if left := rows(t, m, "bridge_unheld"); len(left) != 0 {
					t.Errorf("the new device is one to log out, under the old one's JID: %v", left)
				}
				state := deviceState(t, m)

				old.Client.Store.PushName = "the old one's"
				if err := old.Client.Store.Save(ctx); err == nil && !old.locked.Load() {
					t.Error("the device that is gone was saved") // a locked one writes nothing
				}
				_ = old.Client.Store.Delete(ctx)
				m.handleEvent(old, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
				time.Sleep(50 * time.Millisecond) // what the replacement left running
				if got := deviceState(t, m); !reflect.DeepEqual(got, state) {
					t.Errorf("the old client changed the new device's rows:\nbefore %v\nafter  %v", state, got)
				}
				log.mu.Lock()
				if said := log.said.String(); strings.Contains(said, "Log out the device") {
					t.Errorf("the JID was logged out, and it is the new device's by now:\n%s", said)
				}
				log.mu.Unlock()

				next, dials := startedBridge(t, path, tc.starts, time.Hour)
				session := next.Get(key)
				if session == nil || session.locked.Load() || dials.Load() != 1 {
					t.Fatalf("a restart does not dial the new pairing: %+v", session)
				}
				if got := session.Client.Store; !reflect.DeepEqual(keysOf(got), keys) || got.RegistrationID != registration {
					t.Error("a restart opens the keys of the device that is gone")
				}
			})
		}
	})
}

// The JID may come back as another owner's pairing of the number: what ends the first
// owner's session leaves the other's mapping. Catches the mapping dropped by JID alone,
// and the other owner's session gone at the next start.
func TestASessionsEndLeavesAnotherOwnersPairingOfItsJID(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bridge.db")
	sealer := &fileSealer{path: writeKey(t, dir, "a")}
	pairedSealed(t, path, sealer, "org")
	m, _ := startedBridge(t, path, sealer, time.Hour)
	first := m.Get(sessionKey{owner: "org", address: sealedNumber})
	second := sealedPairing(t, m, "other", 1, nil)
	keys := keysOf(second.Client.Store)
	m.handleEvent(second, &events.PairSuccess{ID: *second.Client.Store.ID})

	_ = first.Client.Store.Delete(context.Background()) // as whatsmeow does before it says so
	m.handleEvent(first, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	if m.Get(first.key()) != nil {
		t.Fatal("the session logged out is still held")
	}
	next, _ := startedBridge(t, path, sealer, time.Hour)
	held := next.Get(second.key())
	if held == nil || held.locked.Load() || !reflect.DeepEqual(keysOf(held.Client.Store), keys) {
		t.Errorf("the other owner's session did not outlive the first one's end: %+v", held)
	}
}

// slowWord is a stream that is slow to take a session's last word: it says it was
// asked, and waits to be let go.
type slowWord struct {
	*Stream
	asked, release chan struct{}
}

func (r *slowWord) PostSessionEvent(event SessionEvent) error {
	if event.Event == "logged_out" {
		close(r.asked)
		<-r.release
	}
	return r.Stream.PostSessionEvent(event)
}

// A session that ends as its owner's new pairing completes is said and forgotten
// before the pairing takes its key, whatever is slow of it. Catches logged_out said
// after the new pairing's connected, which leaves its consumer with a session it
// takes for ended.
func TestASessionsLastWordComesBeforeThePairingThatFollowsIt(t *testing.T) {
	m, held := pullHarness(t)
	old := heldSession(t, m, "org", held.Address, 1)
	slow := &slowWord{Stream: m.stream, asked: make(chan struct{}), release: make(chan struct{})}
	old.deliverBy(delivery{receiver: slow})
	var both sync.WaitGroup
	both.Go(func() { m.handleEvent(old, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut}) })
	<-slow.asked
	both.Go(func() { pairs(t, m, "org", held.Address, 2, deliveryPull) })
	time.Sleep(50 * time.Millisecond)
	close(slow.release)
	both.Wait()
	want := []string{"logged_out/org/unlinked", "connected/org"}
	if got := wordsOf(t, m.stream, old.key().String()); !reflect.DeepEqual(got, want) {
		t.Errorf("the stream says %v, want %v", got, want)
	}
	if now := m.Get(old.key()); now == nil || now == old {
		t.Errorf("the bridge holds %+v, want the new pairing", now)
	}
}

// A session WhatsApp ends as its owner's new pairing takes its place was replaced: its
// end is not said, before or after the pairing's connected. Catches a logout that
// waited for the pairing and was said once it was through, of the session it had just
// connected.
func TestASessionReplacedAsItEndsSaysNothing(t *testing.T) {
	m, held := pullHarness(t)
	m.ackedRetry = slices.Repeat([]time.Duration{20 * time.Millisecond}, 500)
	old := heldSession(t, m, "org", held.Address, 1)
	pairing := func() bool { // has the number's turn, which the logout then waits for
		lock, ok := m.turns.Load(old.key())
		if !ok || lock.(*sync.Mutex).TryLock() {
			if ok {
				lock.(*sync.Mutex).Unlock()
			}
			return false
		}
		return true
	}
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_sessions
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	var both sync.WaitGroup
	both.Go(func() { pairs(t, m, "org", held.Address, 2, deliveryPull) }) // being saved
	for deadline := time.Now().Add(30 * time.Second); !pairing() && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	both.Go(func() { m.handleEvent(old, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut}) })
	time.Sleep(50 * time.Millisecond)
	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	both.Wait()
	if got := wordsOf(t, m.stream, old.key().String()); !reflect.DeepEqual(got, []string{"connected/org"}) {
		t.Errorf("the stream says %v, want the pairing's connected alone", got)
	}
	if now := m.Get(old.key()); now == nil || now == old {
		t.Errorf("the bridge holds %+v, want the new pairing", now)
	}
}

// A process that stops as a pairing's device takes the place of the one that had its
// JID, before it is written, leaves the session with neither: the next start says it is
// logged out, once, and forgets it. A session whose owner has another device goes on,
// and a word its receiver did not take is said by the start after. Catches a session
// nothing connects, its consumer told nothing and waiting for it for good.
func TestASessionWhoseDeviceIsGoneIsEndedAtTheNextStart(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		ctx := context.Background()
		sealer := &fileSealer{path: writeKey(t, t.TempDir(), "a")}
		key := sessionKey{owner: "org", address: sealedNumber}
		stopped := func(t *testing.T, delivery, webhook string) string {
			path := newStore()
			pairedSealed(t, path, sealer, "org")
			st := openStore(t, path)
			defer st.DB.Close()
			st.UseSealer(sealer)
			device := st.NewDevice("org")
			pairedAs(device, 1)
			if err := st.keys.claim(ctx, device, []byte("sealed")); err != nil { // and the process stops
				t.Fatal(err)
			}
			if _, err := st.DB.Exec(`update bridge_sessions set delivery = $1, webhook_url = $2`, delivery, webhook); err != nil {
				t.Fatal(err)
			}
			return path
		}
		over := func(t *testing.T, m *Manager) {
			t.Helper()
			if m.Get(key) != nil || len(rows(t, m, "bridge_sessions")) != 0 || len(rows(t, m, "bridge_sealed_keys")) != 0 {
				t.Errorf("the session is still there: %v", deviceState(t, m))
			}
		}

		t.Run("pulled", func(t *testing.T) {
			path := stopped(t, deliveryPull, "")
			for range 2 {
				m, dials := startedBridge(t, path, sealer, time.Hour)
				if got := wordsOf(t, m.stream, key.String()); !reflect.DeepEqual(got, []string{"logged_out/org/unlinked"}) || dials.Load() != 0 {
					t.Errorf("the stream says %v, %d dialled", got, dials.Load())
				}
				over(t, m)
			}
		})
		t.Run("its receiver down", func(t *testing.T) {
			var up atomic.Bool
			var heard atomic.Int32
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !up.Load() {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				heard.Add(1)
			}))
			defer receiver.Close()
			path := stopped(t, deliveryPush, receiver.URL)
			m, _ := startedBridge(t, path, sealer, time.Hour)
			if m.Get(key) != nil || len(rows(t, m, "bridge_sessions")) != 1 {
				t.Errorf("a session whose word was not taken: %v", deviceState(t, m))
			}
			up.Store(true)
			m, _ = startedBridge(t, path, sealer, time.Hour)
			if heard.Load() != 1 {
				t.Errorf("its end was said %d times", heard.Load())
			}
			over(t, m)
		})
		t.Run("another device of its", func(t *testing.T) {
			path := newStore()
			pairedSealed(t, path, sealer, "org")
			st := openStore(t, path)
			if err := st.SaveMapping(ctx, SessionMapping{DeviceJID: sealedNumber + ":7@s.whatsapp.net", OrganizationID: "org",
				Address: sealedNumber, Delivery: deliveryPull}); err != nil {
				t.Fatal(err)
			}
			st.DB.Close()
			m, dials := startedBridge(t, path, sealer, time.Hour)
			if m.Get(key) == nil || dials.Load() != 1 || len(wordsOf(t, m.stream, key.String())) != 0 {
				t.Errorf("the session its owner has: %+v, %d dialled, %v", m.Get(key), dials.Load(), wordsOf(t, m.stream, key.String()))
			}
		})
	})
}

// A pairing that follows its owner's session as it ends stands with all of what is its
// own: the rule it named, the chats it saw, its mapping. Catches the end that took the
// old session off, and dropped what is kept under the key once the pairing had written
// its own there: with its rule gone, every chat it ignored passed.
func TestASessionsEndTakesNothingOfThePairingThatFollowsIt(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		path := newStore()
		sealer := &fileSealer{path: writeKey(t, t.TempDir(), "a")}
		pairedSealed(t, path, sealer, "org")
		m, _ := startedBridge(t, path, sealer, time.Hour)
		key := sessionKey{owner: "org", address: sealedNumber}
		old := m.Get(key)

		// the end is slow, once the bridge no longer holds the session: at the chats
		// it forgets last, and on Postgres, where a pairing can write meanwhile, at
		// the account's rows, which go before its rule
		old.chats.mu.Lock()
		if strings.HasPrefix(path, "postgres") {
			if _, err := m.store.DB.Exec(`
				create function slow() returns trigger language plpgsql as 'begin perform pg_sleep(0.3); return null; end';
				create trigger slow before delete on bridge_profiles for each statement execute function slow()`); err != nil {
				t.Fatal(err)
			}
		}
		ended, stands := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(ended)
			m.handleEvent(old, &events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
		}()
		for deadline := time.Now().Add(5 * time.Second); m.Get(key) != nil; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the session logged out is still held")
			}
		}

		paired := sealedPairing(t, m, "org", 2, ruleOf(t, `{"revision": "named", "mode": "none", "watch": ["5491100000200"]}`))
		id, watched := *paired.Client.Store.ID, types.NewJID("5491100000200", types.DefaultUserServer)
		go func() {
			defer close(stands)
			m.handleEvent(paired, &events.PairSuccess{ID: id})
			m.handleEvent(paired, messageFrom(watched, "M1", &waE2E.Message{Conversation: proto.String("hola")}))
			if err := m.writeChats(paired); err != nil {
				t.Errorf("writeChats: %v", err)
			}
		}()
		select {
		case <-stands: // it did not wait for the end
		case <-time.After(200 * time.Millisecond):
		}
		old.chats.mu.Unlock()
		<-ended
		<-stands

		next, _ := startedBridge(t, path, sealer, time.Hour)
		if held := next.Get(key); held == nil || held.DeviceJID != id.String() {
			t.Fatalf("a restart holds %+v, want the new pairing", held)
		}
		if got := storedRevision(t, next.store, key.String()); got != "named" {
			t.Errorf("the pairing's rule is %q, want the one it named", got)
		}
		if seen := rows(t, m, "bridge_chats"); len(seen) != 1 {
			t.Errorf("the pairing saw a chat and the store keeps %d", len(seen))
		}
	})
}
