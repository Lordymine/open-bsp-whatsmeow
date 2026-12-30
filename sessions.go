package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Session is one owner's pairing of one WhatsApp account: a whatsmeow client
// plus its consumer's linkage. Address is the canonical bare digits of the
// session's own number (organizations_addresses.address for the 'whatsapp-web'
// service). Two owners may pair one number, each a session of its own, with its
// own linked device and its own stream.
type Session struct {
	Client *whatsmeow.Client
	// The key of this session's bridge_sessions row. Kept here because a
	// remote unlink has whatsmeow delete the device before it hands us the
	// LoggedOut event, and by then Client.Store.ID is gone — the row would
	// outlive the device with nothing left to name it.
	DeviceJID string
	// The owner the pairing named (contract 2's `owner`, contract 1's
	// `organization_id`): with Address, what names the session (key).
	OrganizationID string
	Address        string
	// Empty for the org's shared inbox; set, the member whose personal
	// session this is (organizations_addresses.agent_id).
	AgentID string
	// When it was paired, the zero time for one from before the bridge noted it.
	pairedAt time.Time
	// How its traffic reaches its consumer (delivery, deliverBy): every batch,
	// medium and word about it goes that way and no other.
	howMu sync.RWMutex
	how   delivery
	// Held for reading by whoever hands a file over and then the item that names
	// it, so that both reach one consumer: a session's traffic goes to the stream
	// instead of contract 1's receiver only while nobody has it (Manager.Update).
	handing sync.RWMutex
	// Set while the session is pairing; used to surface QR rotation and
	// completion to the polling endpoint.
	Pending *PendingSession
	// What its device hears, one event at a time (handleEvent).
	events line

	// Groups whose metadata (subject → conversation name) was already sent
	// this process lifetime; re-sending after a restart is harmless.
	groupsMu   sync.Mutex
	groupsSent map[string]struct{}

	// The offline queue being drained, if one is: WhatsApp announces how much it missed
	// (OfflineSyncPreview), sends it, and says when it is done (OfflineSyncCompleted).
	// What is said between those two is one arrival, held in bridge_held and posted
	// together (Manager.deliver).
	offlineMu sync.Mutex
	draining  bool

	// The history syncs kept for import are being imported, and are to be looked
	// at again before the importer stops (intake.go).
	importing, importAgain atomic.Bool

	// A group's subject, kept once GetGroupInfo answers, so every later
	// message can carry conversation_name without another round-trip.
	namesMu    sync.Mutex
	groupNames map[string]string

	// The number WhatsApp files a user under, by the number a dispatch wrote,
	// where the two differ (resolveChat): a Brazilian mobile with the 9 an
	// older user goes without. Kept for the process lifetime, so each written
	// number is asked once; a restart asks again.
	spellings sync.Map // string → types.JID

	// A group's addressing mode (phone-number or LID), learned from inbound
	// traffic and from GetGroupInfo, and kept for the process lifetime: it
	// decides which namespace an outbound mention must speak.
	addrMu   sync.Mutex
	addrMode map[string]types.AddressingMode

	// What a room's line needs from events before it: calls ringing, label
	// names, the favorites list (rooms.go).
	rooms roomMemory

	// A group's facts (groupFacts), kept from its last read until WhatsApp
	// announces a change to it, and its member count as last known, which the
	// change does not make unknown: the judge sizes a group by it (filter.go).
	// joined is the account's groups read whole, at connect and daily since
	// (groups.go).
	factsMu sync.Mutex
	facts   map[string]groupFacts
	sizes   map[string]int
	// The groups read for their size alone, whose community is still to be named
	// (readGroupSize).
	communities map[string]bool
	joined      joinedGroups

	// The channels the account has been seen in, and whether it runs each
	// (channels.go), kept from WhatsApp's answer until it says the account left.
	channelsMu sync.Mutex
	channels   map[string]channel

	// Online while a conversation the account spoke in is engaged (presence.go).
	online onlineHold

	// The history its pairing asked the phone for (historyask.go): what the
	// history handler posts.
	history HistoryAsk

	// The session's delivery window in hours, 0 the bridge's (window). Its
	// mapping keeps it too, which is what the stream and the outbox read.
	windowHours atomic.Int32

	// The rule its pairing named (POST /sessions filter), the session's once it
	// pairs; nil when the pairing named none (filter.go).
	firstRule *filterRule

	// Messages that failed to decrypt and may yet come back, and those whose
	// placeholder was posted (undecryptable.go).
	decryptMu    sync.Mutex
	awaiting     map[string]*time.Timer
	placeholders map[string]time.Time

	// When each app-state collection was last fetched whole (appstate.go).
	recoverMu sync.Mutex
	recovered map[appstate.WAPatchName]time.Time

	// WhatsApp refused this session's client as outdated, and the receiver heard.
	outdated atomic.Bool

	// Another pairing of the number took this session's place (Manager.replace):
	// what its client still hears is no longer the account's word.
	retired atomic.Bool

	// Its keys do not open (devices.go): it is not connected, and its calls are
	// refused, until they do.
	locked atomic.Bool

	// An event was left unhandled, and the session reconnects once the store
	// takes its writes again (intake.go).
	redeliver atomic.Bool

	// The people waiting for their profile's first read, or for another since
	// WhatsApp said it changed (profiles.go).
	profiles profileQueue

	// The account's own profile: when it was last read, and whether a watch
	// reads it daily (profiles.go).
	own ownProfile

	// The chats it has seen, admitted or refused (chats.go).
	chats chatRecords
}

// sessionKey names a session: its owner and its number. Written
// `<address>@<owner>`, it is what a consumer names a session by in a path (the
// owner percent-encoded there), what the bridge answers as `session` on the
// pairing and on every batch and word, and what the session's rows in the
// stream, the outbox and the profiles read are kept under.
type sessionKey struct {
	owner, address string
}

func (k sessionKey) String() string {
	return k.address + "@" + k.owner
}

// parseSessionKey reads `<address>@<owner>`. An address holds no @, so the first
// one splits; ok is false for an address alone, contract 1's name for a session.
func parseSessionKey(raw string) (sessionKey, bool) {
	address, owner, found := strings.Cut(raw, "@")
	if !found {
		return sessionKey{}, false
	}
	return sessionKey{owner: owner, address: address}, true
}

func (s *Session) key() sessionKey {
	return sessionKey{owner: s.OrganizationID, address: s.Address}
}

// delivery is how the session's traffic reaches its consumer now.
func (s *Session) delivery() delivery {
	s.howMu.RLock()
	defer s.howMu.RUnlock()
	return s.how
}

// deliverBy has the session's traffic reach its consumer so from now on.
func (s *Session) deliverBy(how delivery) {
	s.howMu.Lock()
	defer s.howMu.Unlock()
	s.how = how
}

// window is how long the session's items are owed: what it asked, else the
// bridge's.
func (s *Session) window() time.Duration {
	return windowHoursOr(int(s.windowHours.Load()))
}

// word is a lifecycle word about the session, naming it the way both contracts
// do: contract 2 by session and owner, contract 1 by organization and address.
func (s *Session) word(event string, extra map[string]any) SessionEvent {
	return SessionEvent{
		Event:          event,
		Session:        s.key().String(),
		Owner:          s.OrganizationID,
		OrganizationID: s.OrganizationID,
		Address:        s.Address,
		AgentID:        s.AgentID,
		Extra:          extra,
	}
}

// noteGroup keeps what a read of a group says: its subject, the namespace it
// addresses people in, and its facts, which it answers. own names the account
// (ownUsers).
func (s *Session) noteGroup(info *types.GroupInfo, own ...string) groupFacts {
	address := info.JID.ToNonAD().String()
	s.noteGroupName(address, info.Name)
	s.noteAddressingMode(address, info.AddressingMode)
	facts := factsOf(info, own...)
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if s.facts == nil {
		s.facts = make(map[string]groupFacts)
	}
	s.facts[address] = facts
	return facts
}

// cachedGroup answers a group's facts as last read; ok is false when they were
// never read, or forgotten since.
func (s *Session) cachedGroup(address string) (groupFacts, bool) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	facts, ok := s.facts[address]
	return facts, ok
}

// forgetGroup drops a group's facts, so its next line reads them afresh. Its
// member count is kept as last known (groupSize).
func (s *Session) forgetGroup(address string) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if facts, ok := s.facts[address]; ok {
		s.keepSize(address, facts.members)
	}
	delete(s.facts, address)
}

// noteGroupSize keeps a group's member count as an event says it, 0 saying
// nothing.
func (s *Session) noteGroupSize(address string, members int) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	s.keepSize(address, members)
}

// keepSize keeps a member count, the facts' lock held.
func (s *Session) keepSize(address string, members int) {
	if members <= 0 {
		return
	}
	if s.sizes == nil {
		s.sizes = make(map[string]int)
	}
	s.sizes[address] = members
}

// groupSize is a group's member count: its facts', else the last one known
// since they were forgotten; 0 when the bridge never knew it.
func (s *Session) groupSize(address string) int {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if facts, ok := s.facts[address]; ok {
		return facts.members
	}
	return s.sizes[address]
}

// markCommunityDue notes that a group's community is still to be named;
// communityDue answers it, and takeCommunityDue answers it and clears it.
func (s *Session) markCommunityDue(address string) {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	if s.communities == nil {
		s.communities = make(map[string]bool)
	}
	s.communities[address] = true
}

func (s *Session) communityDue(address string) bool {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	return s.communities[address]
}

func (s *Session) takeCommunityDue(address string) bool {
	s.factsMu.Lock()
	defer s.factsMu.Unlock()
	due := s.communities[address]
	delete(s.communities, address)
	return due
}

// noteAddressingMode records what namespace a chat addresses people in.
func (s *Session) noteAddressingMode(chat string, mode types.AddressingMode) {
	if chat == "" || mode == "" {
		return
	}
	s.addrMu.Lock()
	defer s.addrMu.Unlock()
	if s.addrMode == nil {
		s.addrMode = make(map[string]types.AddressingMode)
	}
	s.addrMode[chat] = mode
}

// addressingMode reports the chat's known mode; "" when never observed.
func (s *Session) addressingMode(chat string) types.AddressingMode {
	s.addrMu.Lock()
	defer s.addrMu.Unlock()
	return s.addrMode[chat]
}

// markGroupSent reports whether the group still needed its metadata sent and
// atomically marks it as sent.
func (s *Session) markGroupSent(address string) bool {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	if s.groupsSent == nil {
		s.groupsSent = make(map[string]struct{})
	}
	if _, seen := s.groupsSent[address]; seen {
		return false
	}
	s.groupsSent[address] = struct{}{}
	return true
}

// forgetGroupSent takes back markGroupSent, for a metadata post that failed.
func (s *Session) forgetGroupSent(address string) {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	delete(s.groupsSent, address)
}

// noteGroupName records a group's subject; groupName reports it, "" when this
// process has never fetched it.
func (s *Session) noteGroupName(address, name string) {
	if address == "" || name == "" {
		return
	}
	s.namesMu.Lock()
	defer s.namesMu.Unlock()
	if s.groupNames == nil {
		s.groupNames = make(map[string]string)
	}
	s.groupNames[address] = name
}

func (s *Session) groupName(address string) string {
	s.namesMu.Lock()
	defer s.namesMu.Unlock()
	return s.groupNames[address]
}

// Manager owns all sessions of this bridge instance. One replica by design:
// a WhatsApp session is a single WebSocket.
type Manager struct {
	store   *Store
	openbsp *OpenBSP
	outbox  *Outbox
	stream  *Stream
	pushes  pushes
	log     waLog.Logger

	// Set once the process stops, so that no session connects again (Stop).
	stopping atomic.Bool
	// The devices being linked (mayLink), and those being logged out that no session
	// holds (unlink), which a stop waits for: cut, the phone would go on listing them.
	linking, unlinking sync.WaitGroup

	mu       sync.RWMutex
	sessions map[sessionKey]*Session    // by owner and number
	pending  map[string]*PendingSession // by pairing session id
	// Whose turn it is to change which session a key names (turn).
	turns sync.Map // sessionKey → *sync.Mutex

	// How a profile is read, and the picture contract 1's receiver is handed with it
	// (profiles.go), nil the session's own client, and how often, zero PROFILE_TICK.
	userInfo     func(context.Context, *Session, []types.JID) (map[types.JID]types.UserInfo, error)
	fetchPicture func(context.Context, *Session, types.JID) ([]byte, string, *room, error)
	profileTick  time.Duration

	// What each account may still ask WhatsApp (limits.go), and how a read or a
	// dispatch reaches it, nil the session's own client (wire.go).
	limits limits
	wire   func(*Session) waWire

	// How a pending pairing reaches WhatsApp and answers its first state, nil
	// dialPairing: the session's own client.
	dial func(ctx context.Context, pending *PendingSession, phoneNumber string) (*PairingState, error)

	// The messages not written yet, owed another try (intake.go), and how often
	// a session that left one unhandled tries the store, to reconnect once it
	// takes writes again; zero, never.
	tries      intakeTries
	redelivery time.Duration
	// The waits before an event WhatsApp was told of is tried again, and before a
	// kept history sync is, nil ACKED_RETRY and INTAKE_BACKOFF (intake.go).
	ackedRetry, intakeBackoff []time.Duration

	// The manager's clock, nil time.Now: when a seen chat was announced (chats.go),
	// when a history request's ask went unanswered (historyrequest.go).
	clock func() time.Time

	// The history requests running (historyrequest.go).
	requests historyRequests

	// The streams' media on their way to whoever asked (media.go).
	fetches fetches

	// How a held session's socket is dialled, nil its own client's Connect, and
	// how often a locked session's keys are tried, zero KEYS_RETRY (devices.go).
	connect   func(*Session) error
	keysRetry time.Duration
	// How long a device no session holds is given to log out, zero UNLINK_WAIT.
	unlinkWait time.Duration
	// How long a session resumed at start waits before it is dialled, nil a draw
	// under START_JITTER (startJitter).
	jitter func() time.Duration
}

// Stop closes every session's link and then ends every post, for SHUTDOWN_WAIT at most:
// a receiver that hangs is cut, and what it was sent is posted again by the next start.
// A device being linked is a session first, closed with the others, and one being logged
// out is let go; cut, the next start logs it out (unheld.go). The store is let go after
// it all, and not before.
func (m *Manager) Stop() {
	m.mu.Lock()
	m.stopping.Store(true) // under mayLink's lock: no device is linked from here on
	m.mu.Unlock()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		m.fetches.stop() // no call is left to ask for one, and none of their tries was the file's
		m.linking.Wait()
		var links sync.WaitGroup
		links.Go(m.unlinking.Wait)
		for _, session := range m.Sessions("") {
			links.Go(func() { m.halt(session) })
		}
		links.Wait()
		m.stopPushes()
		m.outbox.Close()
	}()
	select {
	case <-ended:
	case <-time.After(SHUTDOWN_WAIT):
		m.log.Warnf("Still ending %s after the stop: cut. The next start posts what is owed and logs out what is to be", SHUTDOWN_WAIT)
	}
}

// halt closes a session's link, says so in its stream, as of any link that drops, and
// writes what the bridge had yet to of its chats. Contract 1's receiver is not told: a
// word to it is a post, and at a stop it may be gone already.
func (m *Manager) halt(session *Session) {
	linked := m.linked(session)
	if session.Client != nil {
		session.Client.Disconnect()
	}
	if session.delivery().streamed() && linked {
		m.postLinkState(session, "disconnected")
	}
	if err := m.writeChats(session); err != nil {
		m.log.Warnf("Write the chats of %s failed: %v", session.key(), err)
	}
}

// START_JITTER bounds the wait before each session a start resumes is dialled:
// a few seconds drawn at random for each, so a restart does not dial WhatsApp
// for every session at once.
const START_JITTER = 5 * time.Second

func (m *Manager) startJitter() time.Duration {
	if m.jitter != nil {
		return m.jitter()
	}
	return mathrand.N(START_JITTER)
}

// dialResumed dials a session a start resumed, once its jitter has passed: at
// once when it has none, else in the background, so the start does not wait,
// and only if the session is still held then and unlocked.
func (m *Manager) dialResumed(session *Session) {
	dial := func() {
		if err := m.connectSession(session); err != nil {
			m.log.Errorf("Connect %s failed: %v", session.Address, err)
		}
	}
	wait := m.startJitter()
	if wait <= 0 {
		dial()
		return
	}
	time.AfterFunc(wait, func() {
		if m.holds(session) && !session.locked.Load() {
			dial()
		}
	})
}

func NewManager(st *Store, openbsp *OpenBSP, log waLog.Logger) *Manager {
	m := &Manager{
		store:      st,
		openbsp:    openbsp,
		outbox:     NewOutbox(st.DB, openbsp, log.Sub("outbox")),
		stream:     NewStream(st.DB, log.Sub("stream")),
		log:        log,
		sessions:   make(map[sessionKey]*Session),
		pending:    make(map[string]*PendingSession),
		redelivery: REDELIVER_PROBE,
	}
	st.keys.told = m.told
	return m
}

func randomID() string {
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

// Start resumes the outbox and the streams the bridge posts, then connects every
// device already present in the session store, each after its own few seconds of
// jitter (dialResumed) — what an earlier process still owes goes out before anything
// new, the offline queue it held mid-drain included. A stream that is pulled needs no
// resuming: a restart only drops what is past its window. The history syncs it kept
// are imported once each session connects, and the history requests it left running
// end with no_answer.
func (m *Manager) Start(ctx context.Context) error {
	if err := m.outbox.Start(ctx); err != nil {
		return fmt.Errorf("resume outbox: %w", err)
	}
	m.stream.Start()
	if err := m.startPushes(ctx); err != nil {
		return fmt.Errorf("resume the streams posted: %w", err)
	}
	if err := m.loadIntakeTries(ctx); err != nil {
		return fmt.Errorf("load intake tries: %w", err)
	}

	devices, err := m.store.Container.GetAllDevices(ctx)
	if err != nil {
		return fmt.Errorf("load devices: %w", err)
	}

	unheld, err := m.store.Unheld(ctx)
	if err != nil {
		return fmt.Errorf("load the devices to log out: %w", err)
	}

	for _, device := range devices {
		if device.ID == nil {
			continue
		}

		mapping, err := m.store.GetMapping(ctx, device.ID.String())
		if err != nil {
			return fmt.Errorf("load mapping for %s: %w", device.ID, err)
		}
		if owner, left := unheld[device.ID.String()]; left {
			if err := m.endUnheld(ctx, device, owner); err != nil {
				return err
			}
			continue
		}
		if mapping == nil {
			m.log.Warnf("Device %s has no OpenBSP mapping; skipping", device.ID)
			continue
		}
		if mapping.Delivery != deliveryPull && mapping.WebhookURL == "" && m.openbsp.Base() == "" {
			m.log.Warnf("Device %s names no receiver and OPENBSP_URL is unset; skipping", device.ID)
			continue
		}

		session, open, err := m.resume(ctx, device, mapping)
		if err != nil {
			return err
		}
		// what the last process held is owed whether or not the keys open: releasing
		// it needs none
		if err := m.flushOffline(session); err != nil {
			m.log.Errorf("Release the queue held for %s failed: %v", session.key(), err)
		}
		if !open {
			continue // locked: never dialled without its keys
		}
		m.dialResumed(session)
	}

	if err := m.endDeviceless(ctx); err != nil {
		m.log.Errorf("End the sessions whose device is gone failed: %v", err)
	}

	if err := m.endRequestsLeft(ctx); err != nil {
		m.log.Errorf("End the history requests the last process left: %v", err)
	}

	go m.watchForResume()
	go m.writeChatsBehind()
	go m.sweepRequestsBehind()
	return nil
}

// endDeviceless ends each session whose device the store no longer has, as its logout
// would have: WhatsApp unlinked the device and the process stopped before that was said,
// or stopped over a pairing that was given its JID, whose device takes its place in the
// store before it is written. Nothing would connect it, and its consumer would hear
// nothing at all. One whose word does not go out is kept, for the next start to say.
func (m *Manager) endDeviceless(ctx context.Context) error {
	gone, err := m.store.DevicesGone(ctx)
	if err != nil {
		return err
	}
	for _, name := range gone {
		mapping, err := m.store.GetMapping(ctx, name)
		if err != nil {
			return err
		}
		jid, err := types.ParseJID(name)
		if err != nil || mapping == nil {
			continue
		}
		if m.Get(sessionKey{owner: mapping.OrganizationID, address: mapping.Address}) != nil {
			continue // its owner's other device goes on
		}
		device := m.store.NewDevice(mapping.OrganizationID)
		device.ID = &jid
		session := m.register(device, mapping)
		m.log.Warnf("Session %s has no device in the store any more: ending it", session.key())
		if err := m.flushOffline(session); err != nil {
			m.log.Errorf("Release the queue held for %s failed: %v", session.key(), err)
		}
		if err := session.delivery().receiver.PostSessionEvent(session.word("logged_out", map[string]any{"cause": "unlinked"})); err != nil {
			m.log.Errorf("Notify logged_out for %s failed, again on the next start: %v", session.key(), err)
			m.mu.Lock()
			delete(m.sessions, session.key())
			m.mu.Unlock()
			continue
		}
		if err := errors.Join(m.store.keys.forget(ctx, device), m.forget(ctx, session)); err != nil {
			m.log.Errorf("Forget %s failed: %v", session.key(), err)
		}
	}
	return nil
}

// SLEEP_TICK is how often the host is asked whether it has been asleep, and SLEEP_GAP how
// far the wall clock must have run past it before the answer is yes. Generous enough that
// a slow tick is never mistaken for a suspend, short enough that a laptop opened at a red
// light is back before the person looks.
const (
	SLEEP_TICK = 10 * time.Second
	SLEEP_GAP  = 30 * time.Second
)

// beginDrain opens the hold: what follows is the queue WhatsApp kept while we were away.
func (s *Session) beginDrain() {
	s.offlineMu.Lock()
	defer s.offlineMu.Unlock()
	s.draining = true
}

// hostSlept answers whether the wall clock ran further between two ticks than the tick
// itself can explain. Both times must carry no monotonic reading (see watchForResume).
func hostSlept(last, now time.Time) bool {
	return now.Sub(last) >= SLEEP_TICK+SLEEP_GAP
}

// REDIAL_BACKOFF is the wait before dial number N+1 of a session that owes one, by dials
// already failed. The first rungs are short because the usual cause is a lid: the host is
// awake seconds before its network is. The last is the ceiling, kept for the session that
// is refused for a lasting reason.
var REDIAL_BACKOFF = []time.Duration{
	10 * time.Second,
	20 * time.Second,
	40 * time.Second,
	80 * time.Second,
	160 * time.Second,
	5 * time.Minute,
}

// redialWait is the ladder's rung for a session that has failed this many dials — the last
// one for good, so a session that can never dial is tried on the ceiling forever.
func redialWait(failed int) time.Duration {
	return REDIAL_BACKOFF[min(failed, len(REDIAL_BACKOFF)-1)]
}

// watchForResume brings every session's socket back the moment the host wakes. A suspend
// leaves TCP connections that accept writes and never answer, and whatsmeow waits three
// minutes of failed keepalives before dialling again — measured on the monotonic clock,
// which does not advance while the host sleeps, so those three minutes start at RESUME.
// The account is deaf for all of them, and WhatsApp holds everything sent meanwhile in
// its offline queue. A tick that returns far later on the wall clock than it was due is
// the host waking: the sockets from before the sleep are already dead, so dial now.
//
// A dial that fails is not an ending: with no socket there are no keepalives, so nothing
// in whatsmeow ever dials again and the account stays deaf until someone restarts the
// bridge. The lid makes this the ordinary case — the first dial after a resume lands
// before the wifi does and resolves nothing. So a failed dial leaves the session OWING
// one, and every tick pays the debt until it takes, backing off so a session refused for
// a lasting reason is not dialled every ten seconds.
func (m *Manager) watchForResume() {
	// Round(0) strips the monotonic reading — with it, Sub answers in monotonic time and
	// a suspend is invisible by construction, which is the very thing being measured.
	last := time.Now().Round(0)
	owed := map[*Session]int{}      // session → dials already failed
	due := map[*Session]time.Time{} // session → when the next one is owed
	for {
		time.Sleep(SLEEP_TICK)
		now := time.Now().Round(0)
		slept := now.Sub(last)
		woke := hostSlept(last, now)
		last = now

		m.mu.RLock()
		sessions := make([]*Session, 0, len(m.sessions))
		for _, s := range m.sessions {
			sessions = append(sessions, s)
		}
		m.mu.RUnlock()

		if woke {
			m.log.Infof("Host slept ~%s — redialling %d session(s)", slept.Round(time.Second), len(sessions))
			for _, session := range sessions {
				if session.Address == "" {
					continue // still pairing: its socket is the pairing one, and dying is its signal
				}
				if session.locked.Load() {
					continue // no keys to dial with: its own retry connects it (devices.go)
				}
				session.Client.Disconnect()
				owed[session], due[session] = 0, now // dead socket: one is owed right now
			}
		}

		live := make(map[*Session]bool, len(sessions))
		for _, s := range sessions {
			live[s] = true
		}
		for session, at := range due {
			if !live[session] { // logged out while it owed us a dial — nobody to pay
				delete(due, session)
				delete(owed, session)
				continue
			}
			if now.Before(at) {
				continue
			}
			if session.Client.IsConnected() { // whatsmeow got there first
				delete(due, session)
				delete(owed, session)
				continue
			}
			if err := session.Client.Connect(); err != nil {
				wait := redialWait(owed[session])
				owed[session]++
				due[session] = now.Add(wait)
				m.log.Errorf("Redial %s failed (attempt %d): %v — again in %s",
					session.Address, owed[session], err, wait)
				continue
			}
			if owed[session] > 0 {
				m.log.Infof("Redial %s took, after %d failed", session.Address, owed[session])
			}
			delete(due, session)
			delete(owed, session)
		}
	}
}

// newClient is a session's whatsmeow client. A message that does not decrypt is
// asked of the account's own phone too, whose copy arrives as the message itself.
// A decrypted message waits in whatsmeow's buffer until the handler reports it
// written (intake.go), and a history sync's blob is fetched by the bridge, from
// the notification it kept. No file is read past its limit (media.go).
func newClient(device *store.Device, log waLog.Logger) *whatsmeow.Client {
	client := whatsmeow.NewClient(device, log)
	client.AutomaticMessageRerequestFromPhone = true
	client.EnableDecryptedEventBuffer = true
	client.ManualHistorySyncDownload = true
	client.SetMediaHTTPClient(newMediaHTTP())
	return client
}

func (m *Manager) register(device *store.Device, mapping *SessionMapping) *Session {
	client := newClient(device, m.log.Sub("client/"+mapping.Address))
	session := &Session{
		Client:         client,
		DeviceJID:      mapping.DeviceJID,
		OrganizationID: mapping.OrganizationID,
		Address:        mapping.Address,
		AgentID:        mapping.AgentID,
		pairedAt:       mapping.PairedAt,
		how:            m.deliveryOf(mapping),
	}
	session.windowHours.Store(int32(mapping.WindowHours))
	session.locked.Store(holdsPlaceholders(device))
	client.AddEventHandlerWithSuccessStatus(func(evt any) bool { return m.handleEvent(session, evt) })

	m.mu.Lock()
	m.sessions[session.key()] = session
	m.mu.Unlock()

	return session
}

// deliveryOf is how a session's traffic reaches its consumer as its mapping says: by the
// stream, or under contract 1's push at the base its pairing named, or OPENBSP_URL.
func (m *Manager) deliveryOf(mapping *SessionMapping) delivery {
	if mapping.Delivery == deliveryPull {
		return delivery{receiver: m.stream, posted: mapping.Posted}
	}
	return delivery{receiver: m.openbsp.at(mapping.WebhookURL), base: mapping.WebhookURL}
}

// Get is the session key names, nil when the bridge holds none.
func (m *Manager) Get(key sessionKey) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[key]
}

// holds answers whether session is still the one the bridge holds under its
// key: not logged out, and not replaced by a pairing of its owner since.
func (m *Manager) holds(session *Session) bool {
	return m.Get(session.key()) == session
}

// ofAddress is every session of the number, one per owner that holds it.
func (m *Manager) ofAddress(address string) []*Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var found []*Session
	for key, session := range m.sessions {
		if key.address == address {
			found = append(found, session)
		}
	}
	return found
}

// Sessions is every session the bridge holds, or the owner's when one is named,
// in the order of their keys.
func (m *Manager) Sessions(owner string) []*Session {
	m.mu.RLock()
	found := make([]*Session, 0, len(m.sessions))
	for key, session := range m.sessions {
		if owner == "" || key.owner == owner {
			found = append(found, session)
		}
	}
	m.mu.RUnlock()
	slices.SortFunc(found, func(a, b *Session) int { return strings.Compare(a.key().String(), b.key().String()) })
	return found
}

// errAmbiguousSession is a number named alone, contract 1's way, that two
// owners hold: which session it means is for the caller to say, by its key.
var errAmbiguousSession = errors.New("ambiguous session")

// Resolve is the session a route names: `<address>@<owner>`, or an address
// alone, which names the one session of the number while one owner holds it.
// It is nil when the bridge holds none.
func (m *Manager) Resolve(ref string) (*Session, error) {
	if key, ok := parseSessionKey(ref); ok {
		return m.Get(key), nil
	}
	sessions := m.ofAddress(ref)
	switch len(sessions) {
	case 0:
		return nil, nil
	case 1:
		return sessions[0], nil
	}
	return nil, fmt.Errorf("%w: %d owners hold %s, name one as %s@<owner>", errAmbiguousSession, len(sessions), ref, ref)
}

// PendingSession tracks an in-progress pairing so the UI can poll for QR
// rotation (codes expire every ~20s) and completion.
type PendingSession struct {
	ID      string
	Session *Session

	mu          sync.Mutex
	qrCode      string
	pairingCode string
	status      string // pending | paired | error
	reason      string // why it failed: pairTimeout, pairPhoneInvalid, …
	errMessage  string
	createdAt   time.Time
	// Its code was scanned in time, and the device is being linked (mayLink).
	linking bool
	// Paired, it took the place of a session its owner held for the number.
	replaced bool
}

const pendingTTL = 10 * time.Minute

// Why a pairing failed, the reason its error state carries (API.md, When pairing
// fails), WhatsApp's own words beside it in error.
const (
	pairTimeout      = "timeout"       // 10 minutes passed, or WhatsApp closed the pairing
	pairPhoneInvalid = "phone_invalid" // a number WhatsApp will not pair by
	pairBanned       = "banned"        // WhatsApp bars the number
	pairRejected     = "rejected"      // anything else WhatsApp refused
)

// pairNotSaved is what a pairing the store would not take says.
const pairNotSaved = "the bridge could not save the session: pair again"

// fail ends the pairing in error, for reason, unless it already ended or its device is
// being linked, whose own end is the pairing's: answers whether it did.
func (p *PendingSession) fail(reason, message string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failHeld(reason, message)
}

// failHeld is fail for a caller that holds p.mu.
func (p *PendingSession) failHeld(reason, message string) bool {
	if p.status != "pending" || p.linking {
		return false
	}
	p.status, p.reason, p.errMessage = "error", reason, message
	return true
}

// expire ends a pairing whose time is over, for a caller that holds p.mu.
func (p *PendingSession) expire() {
	if time.Since(p.createdAt) > pendingTTL {
		p.failHeld(pairTimeout, "pairing timed out")
	}
}

// mayLink answers whether the device a pairing's code was scanned for is linked, asked
// at the last moment it can be refused: WhatsApp has not been told, and the phone says
// it could not link. A pairing that is over links none, nor does a bridge that is
// stopping: its consumer heard that it failed, and the phone would list a device nobody
// asked for. A code scanned in time counts, whatever the clock says from here on, and a
// stop waits until its device is a session's, or is not linked after all (linkEnded).
//
// It is written down as one to log out until then (unheld.go), and is not linked when
// that fails: the store would not take its session either.
func (m *Manager) mayLink(pending *PendingSession, device types.JID) bool {
	if !m.beginLink(pending) {
		return false
	}
	session := pending.Session
	if err := markUnheldOn(context.Background(), m.store.DB, device.String(), session.OrganizationID); err != nil {
		m.log.Errorf("Write down the device %s before it is linked failed, not linking it: %v", device, err)
		m.linkEnded(session)
		pending.fail(pairRejected, pairNotSaved)
		return false
	}
	return true
}

func (m *Manager) beginLink(pending *PendingSession) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	pending.mu.Lock()
	defer pending.mu.Unlock()
	pending.expire()
	if m.stopping.Load() || pending.status != "pending" || pending.linking {
		return false
	}
	pending.linking = true
	m.linking.Add(1)
	return true
}

// linkEnded is the end of what mayLink let begin, if it did.
func (m *Manager) linkEnded(session *Session) {
	pending := session.Pending
	if pending == nil {
		return
	}
	pending.mu.Lock()
	defer pending.mu.Unlock()
	if pending.linking {
		pending.linking = false
		m.linking.Done()
	}
}

// phoneReason is why WhatsApp would not pair by a number: one it cannot be, or
// anything else it refused.
func phoneReason(err error) string {
	if errors.Is(err, whatsmeow.ErrPhoneNumberTooShort) || errors.Is(err, whatsmeow.ErrPhoneNumberIsNotInternational) {
		return pairPhoneInvalid
	}
	return pairRejected
}

// failedPhone ends a pairing by phone WhatsApp would not start, answering its
// state, which says why, and the error contract 1 answers with.
func failedPhone(pending *PendingSession, err error) (*PairingState, error) {
	err = fmt.Errorf("pair phone: %w", err)
	pending.fail(phoneReason(err), err.Error())
	return pending.state(), err
}

// PairingState is the poll response relayed by whatsapp-web-management.
// Pairing is contract 2's name for the id, SessionID contract 1's.
type PairingState struct {
	Pairing     string `json:"pairing"`
	SessionID   string `json:"session_id"`
	Status      string `json:"status"` // pending | paired | error
	QRCode      string `json:"qr_code,omitempty"`
	PairingCode string `json:"pairing_code,omitempty"`
	// Set once paired: the organizations_addresses.address of the new session,
	// the account's phone number, which on WhatsApp is the same, its key, and whether
	// it replaced a session its owner held for the number.
	Address  string `json:"address,omitempty"`
	Phone    string `json:"phone,omitempty"`
	Session  string `json:"session,omitempty"`
	Replaced *bool  `json:"replaced,omitempty"`
	// Set on error: why, as API.md's table says it, and WhatsApp's own words.
	Reason string `json:"reason,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (p *PendingSession) state() *PairingState {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.expire()
	state := &PairingState{
		Pairing:   p.ID,
		SessionID: p.ID,
		Status:    p.status,
		Address:   p.Session.Address,
		Phone:     p.Session.Address,
		Error:     p.errMessage,
	}
	if p.status == "pending" && !p.linking { // else its person did their part, or can do it no more
		state.QRCode, state.PairingCode = p.qrCode, p.pairingCode
	}
	if p.status == "error" {
		state.Reason = p.reason
	}
	if p.status == "paired" {
		replaced := p.replaced
		state.Session = p.Session.key().String()
		state.Replaced = &replaced
	}
	return state
}

// CreateSession starts pairing a new device for owner and returns the initial
// pairing state: a QR code string (rotated codes are picked up via PendingState
// polling) or, when phoneNumber is given, a phone pairing code. Pairing
// completes asynchronously: on PairSuccess the event handler saves the
// mapping, notifies whatsapp-web-management, and flips the pending status.
// ask is the mapping the pairing asks for, its device and number still to come: the
// caller has checked that a session that is not kept in the stream has somewhere to
// be posted, its WebhookURL or OPENBSP_URL. Its WindowHours is 0 for none: the
// bridge's window, or the one of the session the pairing replaces. history is what
// the pairing asks the phone for, which it hears only now. rule is the filter it
// names, nil for none (Store.SavePairing).
func (m *Manager) CreateSession(
	ctx context.Context, ask SessionMapping, phoneNumber string, history HistoryAsk, rule *filterRule,
) (*PairingState, error) {
	device := m.store.NewDevice(ask.OrganizationID)
	session := &Session{
		Client:         newClient(device, m.log.Sub("client/pairing")),
		OrganizationID: ask.OrganizationID,
		AgentID:        ask.AgentID,
		how:            m.deliveryOf(&ask),
		history:        history,
		firstRule:      rule,
	}
	session.windowHours.Store(int32(ask.WindowHours))
	session.Client.GetClientPayload = pairingPayload(device, history)

	pending := &PendingSession{
		ID:        randomID(),
		Session:   session,
		status:    "pending",
		createdAt: time.Now(),
	}
	session.Pending = pending
	session.Client.PrePairCallback = func(device types.JID, _, _ string) bool { return m.mayLink(pending, device) }
	session.Client.AddEventHandlerWithSuccessStatus(func(evt any) bool { return m.handleEvent(session, evt) })

	m.mu.Lock()
	// Opportunistically drop long-expired pairings so the map doesn't grow.
	for id, p := range m.pending {
		if time.Since(p.createdAt) > 3*pendingTTL {
			delete(m.pending, id)
		}
	}
	m.pending[pending.ID] = pending
	m.mu.Unlock()

	dial := m.dial
	if dial == nil {
		dial = dialPairing
	}
	return dial(ctx, pending, phoneNumber)
}

// dialPairing connects a pending pairing's client to WhatsApp and answers its
// first state: the first QR code, or the code to type on the phone. A pairing
// that fails before either answers its error state, which says why, beside the
// error; one the bridge could not start answers no state.
func dialPairing(ctx context.Context, pending *PendingSession, phoneNumber string) (*PairingState, error) {
	session := pending.Session

	// The QR channel belongs to the QR flow ONLY. Phone pairing has its own
	// out-of-band code, and the channel would still run its QR clock beside
	// it — six rotations, then a "timeout" event that says nothing about the
	// code the person is typing. Opening it there killed the pairing after
	// ~2 minutes.
	if phoneNumber == "" {
		// Use a background context for the QR channel: it must outlive the
		// HTTP request that started the pairing.
		qrChan, err := session.Client.GetQRChannel(context.Background())
		if err != nil {
			return nil, fmt.Errorf("qr channel: %w", err)
		}

		// Consume the QR channel for the whole pairing window, keeping the
		// latest code available to the polling endpoint.
		go func() {
			for item := range qrChan {
				switch item.Event {
				case "code":
					pending.mu.Lock()
					pending.qrCode = item.Code
					pending.mu.Unlock()
				case whatsmeow.QRChannelSuccess.Event:
					// completePairing (via the PairSuccess event) flips the
					// status; nothing to do here.
				default: // timeout, error, multidevice-not-enabled, ...
					reason, message := pairRejected, item.Event
					if item.Event == whatsmeow.QRChannelTimeout.Event {
						reason = pairTimeout
					}
					if item.Error != nil {
						message = item.Error.Error()
					}
					pending.fail(reason, message)
				}
			}
		}()
	}

	if err := session.Client.Connect(); err != nil {
		return nil, fmt.Errorf("connect for pairing: %w", err)
	}

	if phoneNumber != "" {
		code, err := session.Client.PairPhone(
			ctx, phoneNumber, true, whatsmeow.PairClientChrome, "Chrome (Linux)",
		)
		if err != nil {
			state, err := failedPhone(pending, err) // first, so the disconnect says nothing of its own
			session.Client.Disconnect()
			return state, err
		}
		pending.mu.Lock()
		pending.pairingCode = code
		pending.mu.Unlock()
		return pending.state(), nil
	}

	// Wait for the first QR code so the UI has something to render right
	// away; rotations arrive via polling.
	deadline := time.After(15 * time.Second)
	for {
		select {
		case <-deadline:
			pending.fail(pairTimeout, "WhatsApp sent no QR code within 15 seconds")
			session.Client.Disconnect()
			return pending.state(), fmt.Errorf("timed out waiting for QR code")
		case <-time.After(200 * time.Millisecond):
			state := pending.state()
			if state.QRCode != "" || state.Status == "error" {
				if state.Status == "error" {
					session.Client.Disconnect()
					return state, fmt.Errorf("pairing failed: %s", state.Error)
				}
				return state, nil
			}
		}
	}
}

// PendingState returns the current pairing state for polling, or nil for an
// unknown id.
func (m *Manager) PendingState(id string) *PairingState {
	m.mu.RLock()
	pending := m.pending[id]
	m.mu.RUnlock()

	if pending == nil {
		return nil
	}
	return pending.state()
}

// failPending ends an in-flight pairing — a session that never reached an
// address — and drops its client. Sessions that already paired are left
// alone: their disconnects are whatsmeow's ordinary reconnect churn, and
// re-pairing is not what a flaky network calls for. Disconnect runs off the
// event goroutine that delivered the event, which is the one holding the
// socket.
func (m *Manager) failPending(session *Session, reason, message string) {
	if session.Address != "" || session.Pending == nil {
		return
	}
	if !session.Pending.fail(reason, message) {
		return
	}
	m.log.Warnf("Pairing %s failed (%s): %s", session.Pending.ID, reason, message)
	go session.Client.Disconnect()
}

// completePairing is called from the event handler on PairSuccess/Connected
// of a session that has no address yet. A number its owner already holds is
// paired again: the new session takes the old one's place (replace). Another
// owner's session of the number is another session, and the pairing touches
// nothing of it.
//
// The pairing is the owner's session once the store says so, and only then does
// anything say it paired: a session held in memory alone is gone at the next start,
// with the one it replaced. One the store will not take fails, and leaves the
// session its owner had as it was.
func (m *Manager) completePairing(session *Session, ownJID types.JID) {
	defer m.linkEnded(session)
	if session.Address != "" || session.retired.Load() {
		return // the other of the two events completed it, or failed it
	}
	ctx := context.Background()
	key := sessionKey{owner: session.OrganizationID, address: ownJID.User}
	defer m.turn(key)() // the end of the session held there, when it is ending, comes first
	old := m.Get(key)
	replaced := ""
	if old != nil {
		replaced = old.DeviceJID
		// the session keeps its window unless the pairing asked another
		session.windowHours.CompareAndSwap(0, old.windowHours.Load())
	}
	how, paired := session.delivery(), m.now()
	mapping := SessionMapping{
		DeviceJID:      ownJID.String(),
		OrganizationID: session.OrganizationID,
		Address:        ownJID.User,
		AgentID:        session.AgentID,
		WebhookURL:     how.base,
		Delivery:       deliveryPush,
		Posted:         how.posted,
		WindowHours:    int(session.windowHours.Load()),
		PairedAt:       paired,
	}
	if how.streamed() {
		mapping.Delivery = deliveryPull
	}
	if err := m.savePairing(ctx, mapping, replaced, session.firstRule); err != nil {
		session.retired.Store(true) // nothing it hears from here on is a session's
		if errors.Is(err, errStopping) {
			m.log.Warnf("Whether the pairing of %s for %s is saved is for the next start to tell: %v", ownJID, key, err)
			return
		}
		m.log.Errorf("Save the pairing of %s for %s failed, unlinking it: %v", ownJID, key, err)
		m.unlinking.Go(func() { m.unlink(session) })
		m.linkEnded(session)
		if session.Pending != nil {
			session.Pending.fail(pairRejected, pairNotSaved)
		}
		return
	}

	session.Address, session.DeviceJID, session.pairedAt = ownJID.User, ownJID.String(), paired
	m.mu.Lock()
	if old != nil {
		old.retired.Store(true) // first, so nothing the old client hears lands on the new one
	}
	m.sessions[key] = session
	m.mu.Unlock()
	if how.streamed() {
		m.pushTo(key.String(), how.posted) // what the old one left in the stream too
	}

	if session.Pending != nil {
		session.Pending.mu.Lock()
		session.Pending.status = "paired"
		session.Pending.replaced = old != nil
		session.Pending.mu.Unlock()
	}

	if old != nil {
		// the session keeps the chats it has seen: what the old pairing saw of them is
		// written first, so that the new rule clears what it ignores of them, and
		// before the new pairing reads them
		if err := m.writeChats(old); err != nil {
			m.log.Errorf("Write the chats %s's replaced pairing saw failed: %v", old.key(), err)
		}
	}
	if err := m.forgetIgnored(ctx, session, session.firstRule); err != nil {
		m.log.Errorf("Clear the activity of the chats %s's rule ignores failed: %v", key, err)
	}
	if old != nil {
		m.replace(ctx, old, session)
	}

	// the device the pairing linked; device_jid is contract 1's name for it
	if err := how.receiver.PostSessionEvent(
		session.word("connected", map[string]any{"device": ownJID.String(), "device_jid": ownJID.String()}),
	); err != nil {
		m.log.Errorf("Notify connected for %s failed: %v", ownJID, err)
	}
}

// turn waits until nothing else is changing which session key names, a pairing that
// takes the place or the end of the one held, and answers what gives the turn up. The
// two write and drop the same rows, under the key.
func (m *Manager) turn(key sessionKey) (done func()) {
	lock, _ := m.turns.LoadOrStore(key, new(sync.Mutex))
	held := lock.(*sync.Mutex)
	held.Lock()
	return held.Unlock
}

// SAVED_ASK is how often the store is asked whether it has a pairing it may have saved.
const SAVED_ASK = time.Second

// savePairing is Store.SavePairing, tried again briefly (ACKED_RETRY) when the
// store refuses it: WhatsApp has linked the device and says so once.
//
// A try that failed may have landed too, its answer lost, and is not guessed at: logged
// out, the device would be the store's session all the same, and the one it replaced is
// the store's no more. So the store is asked until it says, or the bridge stops:
// errStopping, and the next start goes by what it finds.
func (m *Manager) savePairing(ctx context.Context, mapping SessionMapping, replaced string, rule *filterRule) error {
	waits := ACKED_RETRY
	if m.ackedRetry != nil {
		waits = m.ackedRetry
	}
	err := m.store.SavePairing(ctx, mapping, replaced, rule)
	for _, wait := range waits {
		if err == nil {
			break
		}
		m.log.Warnf("Save the pairing of %s failed, again in %s: %v", mapping.DeviceJID, wait, err)
		time.Sleep(wait)
		err = m.store.SavePairing(ctx, mapping, replaced, rule)
	}
	for err != nil {
		unheld, unsaid := m.store.takeUnheld(ctx, mapping.DeviceJID)
		switch {
		case unsaid == nil && unheld:
			return err
		case unsaid == nil:
			m.store.rereadFilter(sessionKey{owner: mapping.OrganizationID, address: mapping.Address}.String())
			return nil
		case m.stopping.Load():
			return errStopping
		}
		m.log.Warnf("Whether the pairing of %s is saved is not known, asking again in %s: %v", mapping.DeviceJID, SAVED_ASK, unsaid)
		time.Sleep(SAVED_ASK)
	}
	return nil
}

// UNLINK_WAIT is how long a device no session holds is given to connect, and then to log
// out.
const UNLINK_WAIT = 30 * time.Second

func (m *Manager) unlinkWithin() time.Duration {
	if m.unlinkWait > 0 {
		return m.unlinkWait
	}
	return UNLINK_WAIT
}

// replace ends the session its owner's new pairing of the number took the place of
// (retired), before the new one says it is connected. Its client is heard no more, and
// its device is logged out, so the phone lists the new device alone. What the bridge
// keeps for the session goes, as at a logout: a pairing starts with none of it. What
// the old session still owes is kept: its outbox rows go to its own receiver, and its
// stream stays the session's, read on from where its consumer was. So do the history
// syncs it acknowledged and had yet to import, which the new pairing imports into the
// stream it shares with the old one as its connection does (importHistory). The
// messages its device failed to write never come back to a device logged out: they are
// said with an intake gap in the shared stream. A consumer the new pairing does not
// reach (another delivery or receiver) hears logged_out, cause "replaced", since
// nothing of the session reaches it any more, after a gap for each of those syncs and
// the gap for those messages; the same one hears only the new pairing's connected.
func (m *Manager) replace(ctx context.Context, old, session *Session) {
	m.log.Infof("Session %s paired again as %s: logging out %s", session.key(), session.DeviceJID, old.DeviceJID)
	old.stopAwaiting()
	unwritten, err := m.unwrittenLoss(ctx, old.key().String())
	if err != nil {
		m.log.Errorf("Read the messages %s's replaced device left unwritten failed: %v", old.key(), err)
	}
	sayUnwritten := func(to *Session) {
		if unwritten.count == 0 {
			return
		}
		if err := m.writeGap(to, unwritten.extra(gapIntake)); err != nil {
			m.log.Errorf("%d message(s) %s's replaced device left unwritten are lost, and their gap with them: %v",
				unwritten.count, old.key(), err)
		}
	}
	if !old.sameConsumer(session) {
		m.letHistoryGo(old)
		sayUnwritten(old)
		if err := old.delivery().receiver.PostSessionEvent(old.word("logged_out", map[string]any{"cause": "replaced"})); err != nil {
			m.log.Errorf("Notify logged_out for %s failed: %v", old.key(), err)
		}
	}
	sayUnwritten(session)
	if err := m.store.ForgetReplaced(ctx, old.key()); err != nil {
		m.log.Errorf("Forget %s's replaced device %s failed: %v", old.key(), old.DeviceJID, err)
	}
	switch {
	case old.DeviceJID == session.DeviceJID:
		// WhatsApp gave the old device's place, which it had freed, to the new one: a
		// logout would name the new one, and its row went as the new one's was saved
		go old.Client.Disconnect()
	case old.locked.Load():
		m.forgetLocked(ctx, old)
	default:
		m.unlinking.Go(func() { m.unlink(old) })
	}
}

// forgetLocked drops a replaced session's device whose keys never opened: its row,
// the Signal rows hanging off it and its sealed copy. Without its keys WhatsApp
// cannot be asked to log it out, and its container keeps a locked device whatever
// asks (DeleteDevice); but its owner paired the number again, so nothing will open
// it any more, and kept it would only sit in the store with no session to name it.
// The phone lists it until WhatsApp retires it or the person removes it.
func (m *Manager) forgetLocked(ctx context.Context, old *Session) {
	m.log.Warnf("Session %s's replaced device %s is locked: dropping it here only", old.key(), old.DeviceJID)
	if err := m.store.keys.forget(ctx, old.Client.Store); err != nil {
		m.log.Errorf("Drop %s's replaced device %s failed: %v", old.key(), old.DeviceJID, err)
	}
}

// unlink logs a device no session holds out of WhatsApp, which drops it from the
// session store, once it is connected: one just linked is on the pairing's connection
// yet, which cannot. One that does not reach WhatsApp stays, nothing running it, and the
// next start tries again (unheld.go).
func (m *Manager) unlink(session *Session) {
	session.Client.WaitForConnection(m.unlinkWithin())
	m.logOut(session)
}

func (m *Manager) logOut(session *Session) {
	device := session.Client.Store.ID
	ctx, cancel := context.WithTimeout(context.Background(), m.unlinkWithin())
	defer cancel()
	err := m.wireOf(session).Logout(ctx)
	if err == nil || errors.Is(err, whatsmeow.ErrNotLoggedIn) { // the phone removed it already
		return
	}
	m.log.Warnf("Log out the device %s, which no session holds, failed, again on the next start: %v", device, err)
	session.Client.Disconnect()
}

// sameConsumer answers whether o's traffic reaches whoever s's does: the same
// owner's stream, or its receiver under contract 1's push.
func (s *Session) sameConsumer(o *Session) bool {
	mine, theirs := s.delivery(), o.delivery()
	return s.OrganizationID == o.OrganizationID && mine.streamed() == theirs.streamed() && mine.base == theirs.base
}

// postLinkState reports a paired session's socket coming or going.
func (m *Manager) postLinkState(session *Session, state string) {
	m.log.Infof("Session %s %s", session.key(), state)
	_ = m.postSessionEvent(session, state, nil)
}

// SessionStatus is GET /sessions/{session}: contract 2's shape, which keeps
// contract 1's address, connected and logged_in. WebhookURL and Limit are a posted
// stream's alone; WindowHours is the session's window, the bridge's when it asked none;
// FilterRevision is null while no rule is stored.
type SessionStatus struct {
	Session        string         `json:"session"`
	Owner          string         `json:"owner"`
	Address        string         `json:"address"`
	Phone          string         `json:"phone"` // the address, on WhatsApp
	AgentID        string         `json:"agent_id"`
	PairedAt       *string        `json:"paired_at"`
	Delivery       string         `json:"delivery"`
	WebhookURL     string         `json:"webhook_url,omitempty"`
	Limit          int            `json:"limit,omitempty"`
	State          string         `json:"state"` // connected | connecting | disconnected | locked
	Connected      bool           `json:"connected"`
	LoggedIn       bool           `json:"logged_in"`
	WindowHours    int            `json:"window_hours"`
	FilterRevision *string        `json:"filter_revision"`
	Capabilities   map[string]any `json:"capabilities"`
}

func (s *Session) status() SessionStatus {
	connected, loggedIn := false, false
	if s.Client != nil {
		connected, loggedIn = s.Client.IsConnected(), s.Client.IsLoggedIn()
	}
	state := "disconnected"
	switch {
	case s.locked.Load():
		state = "locked"
	case connected && loggedIn:
		state = "connected"
	case connected:
		state = "connecting"
	}
	how := s.delivery()
	return SessionStatus{
		Session:      s.key().String(),
		Owner:        s.OrganizationID,
		Address:      s.Address,
		Phone:        s.Address,
		AgentID:      s.AgentID,
		PairedAt:     pairedStamp(s.pairedAt),
		Delivery:     how.name(),
		WebhookURL:   how.posted.url,
		Limit:        how.posted.limit,
		State:        state,
		Connected:    connected,
		LoggedIn:     loggedIn,
		WindowHours:  int(s.window().Hours()),
		Capabilities: map[string]any{},
	}
}

// pairedStamp is when a session was paired as its consumer is told, nil when nobody noted
// it. It is there to be told before or after another time, and so is whole to the
// millisecond.
func pairedStamp(at time.Time) *string {
	if at.IsZero() {
		return nil
	}
	said := at.UTC().Format("2006-01-02T15:04:05.000Z07:00")
	return &said
}

// errSessionGone is a session that ended, or that another pairing took the place of.
var errSessionGone = errors.New("the session is gone")

// Update gives the session the window, 0 the bridge's and nil the one it has, and the
// delivery it asks from now on, what its stream owes already included: its rows first,
// which the stream, the outbox and the next start read. A pairing of the number comes
// before or after, and one that took the session's place is errSessionGone.
//
// A session that contract 1's push has delivered goes to the stream once it asks for
// anything of its delivery, between two of its items. What it was owed as before goes to
// the address it had, what is held of WhatsApp's queue so far among it: the files its
// messages name are there. A file going to an address that hangs may take longer than the
// caller waits, on every try, so the change is made though the caller is gone.
func (m *Manager) Update(ctx context.Context, session *Session, window *int, ask deliveryAsk) error {
	ctx = context.WithoutCancel(ctx)
	asks := ask != deliveryAsk{}
	if asks && !session.delivery().streamed() {
		session.handing.Lock()
		defer session.handing.Unlock()
	}
	defer m.turn(session.key())()
	if !m.holds(session) {
		return errSessionGone
	}
	key, hours, how := session.key().String(), int(session.windowHours.Load()), session.delivery()
	if window != nil {
		hours = *window
	}
	var posted *posting
	if asks {
		to, err := ask.over(how).posting()
		if err != nil {
			return err
		}
		posted = &to
		if !how.streamed() {
			session.offlineMu.Lock()
			err = m.releaseHeld(session)
			session.offlineMu.Unlock()
			if err != nil {
				return err
			}
		}
	}
	if err := m.store.SaveUpdate(ctx, key, session.DeviceJID, hours, posted); err != nil {
		return err
	}
	session.windowHours.Store(int32(hours))
	if posted != nil {
		session.deliverBy(delivery{receiver: m.stream, posted: *posted})
		m.pushTo(key, *posted)
	}
	return nil
}

// Logout unpairs the session's device and removes it from the session store. Once WhatsApp
// has logged it out the session is forgotten though the caller is gone: the key's turn may
// be a word's, whose receiver takes longer to answer than the caller waits.
func (m *Manager) Logout(ctx context.Context, session *Session) error {
	if session.locked.Load() {
		return errKeysUnavailable // never logged out without its keys
	}
	if err := m.wireOf(session).Logout(ctx); err != nil {
		return fmt.Errorf("logout: %w", err)
	}

	if err := m.forget(context.WithoutCancel(ctx), session); err != nil {
		return fmt.Errorf("forget: %w", err)
	}

	return nil
}

// forget drops everything this bridge keeps about a session whose device is
// gone: the live entry, so a dispatch for the address is answered "unknown" —
// which it now is — rather than "not connected"; the mapping row, so boot stops
// looking for a device that no longer exists; and the session's rows in the
// bridge's tables (Store.ForgetAccount), its rule among them. Its outbox rows are
// still delivered, and its stream is still read. Of a session a pairing replaced
// there is nothing left to forget: replace did, and what is kept under the key is
// the new one's.
func (m *Manager) forget(ctx context.Context, session *Session) error {
	defer m.turn(session.key())()
	return m.forgetHeld(ctx, session)
}

// forgetHeld is forget for a caller that has the key's turn.
func (m *Manager) forgetHeld(ctx context.Context, session *Session) error {
	m.mu.Lock()
	held := m.sessions[session.key()] == session
	if held {
		delete(m.sessions, session.key())
	}
	m.mu.Unlock()

	if !held {
		return nil
	}

	err := m.store.ForgetAccount(ctx, session.DeviceJID, session.key())
	if ruleErr := m.store.ForgetFilter(ctx, session.key().String()); ruleErr != nil {
		err = errors.Join(err, fmt.Errorf("forget the rule: %w", ruleErr))
	}
	if chatsErr := m.forgetChats(ctx, session); chatsErr != nil {
		err = errors.Join(err, fmt.Errorf("forget the chats: %w", chatsErr))
	}
	return err
}
