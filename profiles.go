package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// A person's profile is what WhatsApp says of them beyond their messages: their
// about text, a business's verified name and its level, their picture — its id,
// and the picture itself, handed over like any medium (pictureOf) —
// their LID and how many devices they use. An account reads it the first time
// it meets someone — their first message, or its own first one to them — again
// when WhatsApp says their picture or about changed, and whenever a consumer
// asks (GET /profiles), and posts it on the contacts feed as the person's
// `extra.profile`. Every field is sent, empty when WhatsApp says nothing of it,
// so a read replaces the one before it whole.
//
// The account's own profile is read the same way and posted to the management
// function as the `profile` session event: when the session connects, daily
// since, and whenever WhatsApp tells the account's devices its picture or about
// changed.

// PROFILE_BATCH is how many people one read asks WhatsApp about, and PROFILE_TICK
// how often a session reads: a pairing's history meets thousands of people, and
// asking about all of them at once is a burst WhatsApp throttles.
const (
	PROFILE_BATCH = 20
	PROFILE_TICK  = 10 * time.Second
)

// PROFILE_TRIES bounds the reads of a batch that keep failing.
const PROFILE_TRIES = 3

// ProfileData is a person's profile as the contacts feed carries it.
type ProfileData struct {
	About         string `json:"about"`
	VerifiedName  string `json:"verified_name"`
	VerifiedLevel string `json:"verified_level"`
	PictureID     string `json:"picture_id"`
	Picture       string `json:"picture"`
	LID           string `json:"lid"`
	Devices       int    `json:"devices"`
	ReadAt        string `json:"read_at"`
}

// profileOf is what WhatsApp answered of one person.
func profileOf(info types.UserInfo, at time.Time) ProfileData {
	profile := ProfileData{
		About:     info.Status,
		PictureID: info.PictureID,
		Devices:   len(info.Devices),
		ReadAt:    at.UTC().Format(time.RFC3339),
	}
	if !info.LID.IsEmpty() {
		profile.LID = info.LID.ToNonAD().String()
	}
	if info.VerifiedName != nil {
		profile.VerifiedName = info.VerifiedName.Details.GetVerifiedName()
		profile.VerifiedLevel = info.VerifiedName.VerifiedLevel
	}
	return profile
}

// profileQueue is a session's people waiting for their first read, or for
// another one.
type profileQueue struct {
	mu      sync.Mutex
	met     map[string]bool
	waiting []queuedPerson
	tries   map[string]int
	running bool
}

type queuedPerson struct {
	address string
	jid     types.JID
	// read again: a person read before, whom WhatsApp said changed
	again bool
}

// meet is the account meeting somebody: the first time this process sees them,
// they wait for their profile's first read, unless the account read it before.
func (m *Manager) meet(session *Session, jid, alt types.JID) {
	if session.Address == "" || jid.IsEmpty() || jid.Server == types.GroupServer ||
		jid.Server == types.BroadcastServer || jid.Server == types.NewsletterServer {
		return
	}
	jid, alt = plainJID(jid), plainJID(alt)
	address := canonicalUser(session, jid, alt)
	if address == session.Address {
		return
	}
	// a phone number is what WhatsApp answers most about
	if alt.Server == types.DefaultUserServer {
		jid = alt
	}
	queue := &session.profiles
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if queue.met == nil {
		queue.met = make(map[string]bool)
		queue.tries = make(map[string]int)
	}
	if queue.met[address] {
		return
	}
	queue.met[address] = true
	m.enqueue(session, queuedPerson{address: address, jid: jid})
}

// metHere answers whether the account met the person in this process: in a chat
// its rule admitted, since nothing else is met.
func (q *profileQueue) metHere(address string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.met[address]
}

// enqueue puts a person in line for a read, the queue's lock held.
func (m *Manager) enqueue(session *Session, person queuedPerson) {
	queue := &session.profiles
	queue.waiting = append(queue.waiting, person)
	if !queue.running {
		queue.running = true
		go m.readProfiles(session)
	}
}

// personChanged is WhatsApp saying somebody's picture or about changed, judged
// first: the account's own is always read again, anybody else's only while the
// rule admits them on the contacts feed (admitsPerson).
func (m *Manager) personChanged(session *Session, jid types.JID) error {
	if session.Address == "" || jid.IsEmpty() || jid.Server == types.GroupServer ||
		jid.Server == types.BroadcastServer || jid.Server == types.NewsletterServer {
		return nil
	}
	if !slices.Contains(ownUsers(session), jid.User) {
		if admitted, err := m.admitsPerson(session, jid, types.JID{}); err != nil || !admitted {
			return err
		}
	}
	m.profileChanged(session, jid)
	return nil
}

// profileChanged is WhatsApp saying somebody's picture or about changed. The
// account's own is read again now; a person's the account read before is in
// line to be read again, and one it never read is none of its business. A
// group's photo is the group's line (pictureChange).
func (m *Manager) profileChanged(session *Session, jid types.JID) {
	if session.Address == "" || jid.IsEmpty() || jid.Server == types.GroupServer ||
		jid.Server == types.BroadcastServer || jid.Server == types.NewsletterServer {
		return
	}
	if slices.Contains(ownUsers(session), jid.User) {
		go m.readOwnProfile(session, true)
		return
	}
	address := canonicalUser(session, jid.ToNonAD(), types.JID{})
	queue := &session.profiles
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if queue.tries == nil {
		queue.tries = make(map[string]int)
	}
	for _, person := range queue.waiting {
		if person.address == address && person.again {
			return
		}
	}
	m.enqueue(session, queuedPerson{address: address, jid: addressJID(address), again: true})
}

// readProfiles reads the session's waiting people a batch a tick, for as long as
// the session is the manager's.
func (m *Manager) readProfiles(session *Session) {
	tick := m.profileTick
	if tick == 0 {
		tick = PROFILE_TICK
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for range ticker.C {
		if !m.holds(session) {
			return
		}
		m.readWaiting(session)
	}
}

// readWaiting reads one batch of the people waiting: those the account never
// read, and those it did and WhatsApp said changed, each judged again as it
// leaves the line, since the rule may have changed while they waited: one the
// rule no longer admits on the contacts feed is not read, and one it cannot judge
// yet waits again. While WhatsApp floods the account's reads of people
// (limits.go) it reads nobody, and a flood it meets starts one, which is no
// failed try of the people it was reading.
func (m *Manager) readWaiting(session *Session) {
	if m.limits.flooded(session.Address, familyPeople) > 0 {
		return
	}
	queue := &session.profiles
	queue.mu.Lock()
	n := min(PROFILE_BATCH, len(queue.waiting))
	batch := append([]queuedPerson(nil), queue.waiting[:n]...)
	queue.waiting = queue.waiting[n:]
	queue.mu.Unlock()
	if len(batch) == 0 {
		return
	}

	ctx := context.Background()
	due := batch[:0]
	var unjudged []queuedPerson
	for _, person := range batch {
		admitted, err := m.admitsPerson(session, person.jid, types.JID{})
		if err != nil {
			unjudged = append(unjudged, person)
			continue
		}
		if !admitted {
			continue
		}
		read, err := m.store.ProfileRead(ctx, session.key().String(), person.address)
		if err != nil {
			m.log.Errorf("Check profile of %s failed: %v", person.address, err)
		}
		if read == person.again {
			due = append(due, person)
		}
	}
	if len(unjudged) > 0 {
		m.log.Warnf("%d profile(s) for %s wait until the rule reads", len(unjudged), session.Address)
		queue.mu.Lock()
		queue.waiting = append(queue.waiting, unjudged...)
		queue.mu.Unlock()
	}
	if len(due) == 0 {
		return
	}
	_, err := m.postProfiles(ctx, session, due)
	if err == nil {
		m.limits.cleared(session.Address, familyPeople)
		return
	}
	m.log.Warnf("Read %d profile(s) for %s failed: %v", len(due), session.Address, err)
	flood := isFlood(err)
	if flood {
		m.limits.flood(session.Address, familyPeople)
	}
	queue.mu.Lock()
	defer queue.mu.Unlock()
	for _, person := range due {
		if flood {
			queue.waiting = append(queue.waiting, person)
			continue
		}
		if queue.tries[person.address]++; queue.tries[person.address] < PROFILE_TRIES {
			queue.waiting = append(queue.waiting, person)
		}
	}
}

// postProfiles reads people's profiles and posts them on the contacts feed, and
// once they are, notes each as read: nobody reads one noted again. It answers the
// profiles it posted, by address.
func (m *Manager) postProfiles(ctx context.Context, session *Session, people []queuedPerson) (map[string]ProfileData, error) {
	jids := make([]types.JID, len(people))
	for i, person := range people {
		jids[i] = person.jid
	}
	infos, err := m.readUserInfo(ctx, session, jids)
	if err != nil {
		return nil, err
	}
	session.handing.RLock() // from the first picture to the batch that names it
	defer session.handing.RUnlock()
	now := time.Now()
	profiles := make(map[string]ProfileData, len(people))
	batch := WebhookBatch{OrganizationAddress: session.Address}
	for _, person := range people {
		info, ok := infos[person.jid]
		if !ok {
			continue
		}
		profile := profileOf(info, now)
		profile.Picture = m.pictureOf(ctx, session, person, info.PictureID)
		profiles[person.address] = profile
		batch.Contacts = append(batch.Contacts, WebhookContact{
			Address: person.address,
			Extra:   map[string]any{"profile": profile},
		})
	}
	if len(batch.Contacts) == 0 {
		return profiles, nil
	}
	if err := m.deliver(session, batch); err != nil {
		return nil, fmt.Errorf("%w: a profile read is not posted: %w", errStore, err)
	}
	for address, profile := range profiles {
		if err := m.store.SaveProfileRead(ctx, session.key().String(), address, now, profile.PictureID, profile.Picture); err != nil {
			m.log.Errorf("Note profile of %s read failed, so it is read again when they are met: %v", address, err)
		}
	}
	return profiles, nil
}

// readUserInfo asks WhatsApp what it says of people. It can be asked of a number and
// of a LID; whatsmeow fails the whole read for anybody else in it, so of them it says
// nothing here, and the others are read.
func (m *Manager) readUserInfo(ctx context.Context, session *Session, jids []types.JID) (map[types.JID]types.UserInfo, error) {
	jids = slices.DeleteFunc(slices.Clone(jids), func(jid types.JID) bool {
		return jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer
	})
	if len(jids) == 0 {
		return nil, nil
	}
	if m.userInfo != nil {
		return m.userInfo(ctx, session, jids)
	}
	if !session.Client.IsConnected() {
		return nil, whatsmeow.ErrNotConnected
	}
	return session.Client.GetUserInfo(ctx, jids)
}

// OWN_PROFILE_EVERY is how long the account's own profile goes unread with
// nothing said of it: WhatsApp tells the account's devices of a new picture,
// not of every change (a business's verified name). OWN_PROFILE_TICK is how
// often a watch looks whether it is due.
const (
	OWN_PROFILE_EVERY = 24 * time.Hour
	OWN_PROFILE_TICK  = time.Hour
)

// ownProfile is when the account's own profile was last read and posted.
type ownProfile struct {
	mu       sync.Mutex
	readAt   time.Time
	watching atomic.Bool
}

// watchOwnProfile reads the account's own profile now and daily since, for as
// long as the session is the manager's: a read that fails is tried again on the
// next tick. A session is watched once, however often it reconnects.
func (m *Manager) watchOwnProfile(session *Session) {
	if !session.own.watching.CompareAndSwap(false, true) {
		return
	}
	go func() {
		ticker := time.NewTicker(OWN_PROFILE_TICK)
		defer ticker.Stop()
		for {
			if !m.holds(session) {
				return
			}
			m.readOwnProfile(session, false)
			<-ticker.C
		}
	}()
}

// readOwnProfile reads the account's own profile and posts it as the `profile`
// session event: when WhatsApp said it changed, or when it is due.
func (m *Manager) readOwnProfile(session *Session, changed bool) {
	own := &session.own
	own.mu.Lock()
	defer own.mu.Unlock()
	if !changed && time.Since(own.readAt) < OWN_PROFILE_EVERY {
		return
	}
	ctx := context.Background()
	self := queuedPerson{address: session.Address, jid: types.NewJID(session.Address, types.DefaultUserServer)}
	infos, err := m.readUserInfo(ctx, session, []types.JID{self.jid})
	if err != nil {
		m.log.Warnf("Read own profile of %s failed: %v", session.Address, err)
		return
	}
	info, ok := infos[self.jid]
	if !ok {
		m.log.Warnf("WhatsApp said nothing of %s's own profile", session.Address)
		return
	}
	session.handing.RLock() // the picture, and the word that names it
	defer session.handing.RUnlock()
	now := time.Now()
	profile := profileOf(info, now)
	profile.Picture = m.pictureOf(ctx, session, self, info.PictureID)
	if m.postSessionEvent(session, "profile", map[string]any{"profile": profile}) != nil {
		return
	}
	if err := m.store.SaveProfileRead(ctx, session.key().String(), session.Address, now, profile.PictureID, profile.Picture); err != nil {
		m.log.Errorf("Note own profile of %s read failed: %v", session.Address, err)
	}
	own.readAt = now
}

// PICTURE_TIMEOUT bounds the download of one profile picture, before its server
// answers and after.
var PICTURE_TIMEOUT = 30 * time.Second

// PICTURE_ANSWER is how long a stream's picture has to come, from its link on: whoever
// reads an item asks for its pictures one after another, up to PROFILE_BATCH of them, and
// takes the item once it has them all.
var PICTURE_ANSWER = 15 * time.Second

// pictureOf names a person's profile picture to the session's consumer, "" when they have
// none, or none this account may see. A stream's is a medium of the profile that carries
// it, named anew with every one.
func (m *Manager) pictureOf(ctx context.Context, session *Session, person queuedPerson, pictureID string) string {
	if pictureID == "" {
		return ""
	}
	if openbsp, pushed := session.delivery().receiver.(*OpenBSP); pushed {
		return m.carryPicture(ctx, session, openbsp, person, pictureID)
	}
	uri, err := m.stream.KeepMedium(session.key().String(), StreamMedium{
		MimeType: "image/jpeg", Name: person.address + ".jpg",
		Source: mediumSource{Kind: sourceProfile, Peer: person.jid.String()},
	})
	if err != nil {
		m.log.Warnf("Keep where the picture of %s is for %s failed: %v", person.address, session.Address, err)
		return ""
	}
	return uri
}

// readProfilePicture downloads the thumbnail of a person's picture, as it is by now, for
// whoever asked for the medium that names it (readMedium).
func (m *Manager) readProfilePicture(ctx context.Context, session *Session, peer string) ([]byte, *room, error) {
	ctx, late := context.WithTimeout(ctx, PICTURE_ANSWER)
	defer late()
	info, err := m.askPicture(ctx, session, addressJID(peer), &whatsmeow.GetProfilePictureParams{Preview: true})
	if err != nil {
		return nil, nil, err
	}
	if info == nil || info.URL == "" && info.DirectPath == "" {
		return nil, nil, fmt.Errorf("%w: it was taken off, or hidden from the account", errGone)
	}
	data, _, held, err := m.readPicture(ctx, session, info, readBudget)
	if errors.Is(err, errOverLimit) {
		return nil, nil, tooLarge(PICTURE_MAX + 1)
	}
	return data, held, err
}

// carryPicture hands a person's picture to contract 1's receiver, and answers its uri: the
// one it was handed already while WhatsApp names the same picture, else that of its
// thumbnail, fetched and stored through /media as a picture.
func (m *Manager) carryPicture(ctx context.Context, session *Session, receiver *OpenBSP, person queuedPerson, pictureID string) string {
	if keptID, kept, err := m.store.ProfilePicture(ctx, session.key().String(), person.address); err == nil &&
		keptID == pictureID && kept != "" {
		return kept
	}
	fetch := m.fetchPicture
	if fetch == nil {
		fetch = m.downloadThumbnail
	}
	data, mime, held, err := fetch(ctx, session, person.jid)
	defer held.leave()
	if err != nil {
		m.log.Warnf("Fetch picture of %s for %s failed: %v", person.address, session.Address, err)
		return ""
	}
	if len(data) == 0 {
		return ""
	}
	uri, err := receiver.UploadPicture(session, person.address+".jpg", mime, data)
	if err != nil {
		m.log.Warnf("Store picture of %s for %s failed: %v", person.address, session.Address, err)
		return ""
	}
	return uri
}

// downloadThumbnail downloads a person's profile thumbnail, what an avatar shows, and
// answers it with its type and its room: a picture's URL answers a plain GET until it
// expires.
func (m *Manager) downloadThumbnail(ctx context.Context, session *Session, jid types.JID) ([]byte, string, *room, error) {
	info, err := m.wireOf(session).GetProfilePictureInfo(ctx, jid, &whatsmeow.GetProfilePictureParams{Preview: true})
	if err != nil || info == nil || info.URL == "" {
		if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) || errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized) {
			return nil, "", nil, nil
		}
		return nil, "", nil, err
	}
	return downloadPicture(ctx, info.URL, carryBudget)
}

// readPicture fetches a picture's bytes, and answers them with their type and the room they
// have in budget: off its link, or, where WhatsApp tells its path on the media servers
// alone, as it does of a channel's, through the session's client.
func (m *Manager) readPicture(ctx context.Context, session *Session, info *types.ProfilePictureInfo, budget *budget) ([]byte, string, *room, error) {
	if info.URL != "" {
		return downloadPicture(ctx, info.URL, budget)
	}
	data, held, err := download{
		most: PICTURE_MAX,
		hold: func(ctx context.Context, size int64) (*room, error) { return budget.hold(ctx, size, "") },
		read: func(ctx context.Context) ([]byte, error) {
			return m.wireOf(session).DownloadMediaWithOnlyPath(ctx, info.DirectPath)
		},
		touch: func() error { return nil }, // no try is counted: no picture is large enough to stop the process
		let:   func() {},
	}.run(ctx)
	if err != nil {
		return nil, "", nil, err
	}
	held.keep(int64(len(data)))
	return data, http.DetectContentType(data), held, nil
}

// downloadPicture fetches a picture's bytes off the link WhatsApp answered for it, at
// most PICTURE_MAX, once its server answered and there is room for them in budget, and
// answers them with their type and that room.
func downloadPicture(ctx context.Context, link string, budget *budget) (data []byte, mime string, held *room, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	late := time.AfterFunc(PICTURE_TIMEOUT, func() { cancel(fmt.Errorf("a picture took over %s", PICTURE_TIMEOUT)) })
	defer late.Stop()
	defer func() {
		if err != nil {
			held.leave()
			held = nil
			if cause := context.Cause(ctx); cause != nil {
				err = cause
			}
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return nil, "", nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", nil, whatsmeow.DownloadHTTPError{Response: resp}
	}
	late.Stop() // the wait for room is not the server's
	if held, err = holdAnswer(ctx, budget, resp, PICTURE_MAX); err != nil {
		return nil, "", nil, err
	}
	late.Reset(PICTURE_TIMEOUT)
	if data, err = io.ReadAll(io.LimitReader(resp.Body, PICTURE_MAX+1)); err != nil {
		return nil, "", held, err
	}
	if len(data) > PICTURE_MAX {
		return nil, "", held, fmt.Errorf("a picture of more than the %d bytes read of one: %w", PICTURE_MAX, errOverLimit)
	}
	if mime = resp.Header.Get("Content-Type"); mime == "" {
		mime = "image/jpeg"
	}
	return data, mime, held, nil
}
