package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Intake is the moment WhatsApp hands the bridge a message, decrypted. whatsmeow
// keeps the plaintext in its decrypted-event buffer (whatsmeow_event_buffer) and
// tells WhatsApp it has the message only once the handler reports it handled, so
// the handler reports that only once the item is written: to the stream, the
// outbox, the offline hold or the kept history. A write that fails leaves the
// message unacknowledged and its plaintext in the buffer; WhatsApp delivers it
// again, on the next connection, and whatsmeow replays it from the buffer
// without decrypting twice. One the buffer itself refuses is owed the same way,
// though the handler never sees it (unwritten.go). Nothing waits in memory alone.
//
// A message that is never written, however often it comes back (its conversion
// panics, the store refuses its row), is let go after INTAKE_TRIES, with a gap
// of cause "intake" that names its chat, when it is known, so it is not owed forever.

// INTAKE_TRIES is how many times one message is tried before it is let go.
const INTAKE_TRIES = 5

// INTAKE_BACKOFF is the wait before a kept history sync is tried again, by tries
// already failed; the last rung repeats.
var INTAKE_BACKOFF = []time.Duration{
	10 * time.Second,
	30 * time.Second,
	time.Minute,
	5 * time.Minute,
}

// historyWait is INTAKE_BACKOFF's rung for a kept history sync that failed this
// many tries, or the manager's own ladder when it has one.
func (m *Manager) historyWait(failed int) time.Duration {
	ladder := INTAKE_BACKOFF
	if len(m.intakeBackoff) > 0 {
		ladder = m.intakeBackoff
	}
	return ladder[min(failed, len(ladder)-1)]
}

// INTAKE_TRIES_KEPT is how long a message's failed tries are remembered: past it
// WhatsApp holds no message for a device, so none comes back.
const INTAKE_TRIES_KEPT = 14 * 24 * time.Hour

// intakeTries is which messages failed and are owed another try, by session key
// and message id: a success then forgets the tries kept in the store. Loaded at
// start, as a replay may come to the next process.
type intakeTries struct {
	mu      sync.Mutex
	failing map[string]bool
}

func triesKey(session, id string) string {
	return session + " " + id
}

func (t *intakeTries) note(session, id string, failing bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failing == nil {
		t.failing = make(map[string]bool)
	}
	if failing {
		t.failing[triesKey(session, id)] = true
	} else {
		delete(t.failing, triesKey(session, id))
	}
}

func (t *intakeTries) failed(session, id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failing[triesKey(session, id)]
}

// loadIntakeTries reads the messages a previous process failed to write, past
// those WhatsApp will not deliver again.
func (m *Manager) loadIntakeTries(ctx context.Context) error {
	if err := m.forgetOldTries(ctx); err != nil {
		return err
	}
	return m.noteTries(ctx, true, `select address, message_id from bridge_intake_tries`)
}

// forgetOldTries forgets the tries at messages WhatsApp will not deliver again.
func (m *Manager) forgetOldTries(ctx context.Context) error {
	return m.noteTries(ctx, false, `
		delete from bridge_intake_tries where at < $1 returning address, message_id`,
		time.Now().Add(-INTAKE_TRIES_KEPT).UnixMilli())
}

// noteTries notes the messages query answers.
func (m *Manager) noteTries(ctx context.Context, failing bool, query string, args ...any) error {
	rows, err := m.store.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var session, id string
		if err := rows.Scan(&session, &id); err != nil {
			return err
		}
		m.tries.note(session, id, failing)
	}
	return rows.Err()
}

// line lets one through at a time, in the order they came to it.
type line struct {
	mu   sync.Mutex
	last chan struct{} // closed once the last that came is through
}

// wait returns once everybody that came before is through, and answers what says that
// its caller is.
func (l *line) wait() (through func()) {
	mine := make(chan struct{})
	l.mu.Lock()
	before := l.last
	l.last = mine
	l.mu.Unlock()
	if before != nil {
		<-before
	}
	return func() { close(mine) }
}

// handleEvent is whatsmeow's handler. It answers whether the event is handled,
// which for a message is whether WhatsApp hears that it was received: only once
// what the message says is written, or once it is let go with a gap. An event
// left unhandled is owed again by WhatsApp on the session's next connection,
// which comes once the store takes writes again (owesRedelivery).
//
// A session's events are handled one at a time, in the order they come. whatsmeow
// alone would not have it so: it goes on to the next one when a handler takes over
// five minutes, and a connection made again starts on its own while the last one's
// handler runs. So an edit would come before the message whose file is still on its
// way, and what a device hears while its pairing is being saved would be no one's.
//
// What a device that has no session hears (retired) is written nowhere, so it is left
// unhandled as well: the device is on its way out, or the bridge stopped before its store
// said whether it has the pairing, and the next start may find that it does.
func (m *Manager) handleEvent(session *Session, evt any) bool {
	defer session.events.wait()()
	if session.retired.Load() {
		return false
	}
	handled := m.heard(session, evt)
	if !handled {
		m.owesRedelivery(session)
	}
	return handled
}

// heard handles an event now, whatever is before it in the session's line: one that is the
// answer to a consumer's call, which is not to wait for a file on its way.
func (m *Manager) heard(session *Session, evt any) bool {
	session.handing.RLock()
	defer session.handing.RUnlock()
	err := m.handleSafely(session, evt)
	id, message := messageID(evt)
	if !message {
		if err == nil {
			return true
		}
		if lost, acked := m.ackedBefore(session, evt); acked {
			return m.retryAcked(session, evt, err, lost)
		}
		m.log.Errorf("Handle %T for %s failed: %v", evt, session.key(), err)
		return false
	}

	key := session.key().String()
	if errors.Is(err, errUnjudged) {
		// nothing is wrong with the message: it waits for its rule, uncounted
		m.log.Errorf("Message %s for %s held back until its rule reads: %v", id, key, err)
		return false
	}
	if err == nil {
		m.forgetTry(key, id)
		m.forgetTry(key, mediaTry(id))
		return true
	}

	tries, terr := m.triesAt(key, id)
	switch {
	case terr != nil:
	case tries >= INTAKE_TRIES:
		m.log.Warnf("Message %s for %s came again and is not written, as its gap said: %v", id, key, err)
		return true
	case tries == INTAKE_TRIES-1:
		return m.letGo(session, evt, id, err)
	default:
		tries, terr = m.countTry(key, id)
	}
	if terr != nil {
		m.log.Errorf("Message %s for %s not written, left for WhatsApp to deliver again: %v (its try not counted: %v)",
			id, key, err, terr)
		return false
	}
	m.log.Errorf("Message %s for %s not written (try %d of %d), left for WhatsApp to deliver again: %v",
		id, key, tries, INTAKE_TRIES, err)
	return false
}

// letGo lets a message go that failed its last try with err, with a gap. The try is
// counted once the gap is written, so a message with INTAKE_TRIES counted has been let go
// and said. They are kept, for WhatsApp may bring it at every connection all the same:
// whatsmeow acknowledges nothing it could not keep. What forgets them is the message
// written after all, or INTAKE_TRIES_KEPT.
func (m *Manager) letGo(session *Session, evt any, id string, err error) bool {
	key, lost := session.key().String(), messageLoss(session, evt)
	if gerr := m.writeGap(session, lost.extra(gapIntake)); gerr != nil {
		m.log.Errorf("Message %s for %s failed %d times, and its gap with it: %v", id, key, INTAKE_TRIES, gerr)
		return false
	}
	m.log.Errorf("Message %s for %s failed %d times, let go with a gap: %v", id, key, INTAKE_TRIES, err)
	m.forgetTry(key, mediaTry(id))
	if _, err := m.countTry(key, id); err != nil {
		m.log.Warnf("Count the last try of message %s for %s failed, its gap is said again if it comes: %v", id, key, err)
	}
	if err := m.forgetOldTries(context.Background()); err != nil {
		m.log.Warnf("Forget the tries of old messages failed: %v", err)
	}
	return true
}

// messageID is what the tries at a message are counted under: its id or, of one
// whatsmeow could not keep, its hash. ok is false for an event that is no message.
func messageID(evt any) (id string, ok bool) {
	switch v := evt.(type) {
	case *events.Message:
		return v.Info.ID, true
	case *unbuffered:
		return v.hash, true
	}
	return "", false
}

// messageLoss is the loss of a message let go: when it was sent and in which chat, or
// now and in any chat when it does not say.
func messageLoss(session *Session, evt any) loss {
	at, chat := time.Now(), ""
	if message, ok := evt.(*events.Message); ok {
		chat = conversationOf(session, message.Info.MessageSource)
		if !message.Info.Timestamp.IsZero() {
			at = message.Info.Timestamp
		}
	}
	lost := loss{from: at, to: at, count: 1, anyChat: chat == ""}
	lost.chat(chat)
	return lost
}

// triesAt is how many tries at id are counted.
func (m *Manager) triesAt(session, id string) (tries int, err error) {
	err = m.store.DB.QueryRow(`
		select coalesce(max(tries), 0) from bridge_intake_tries where address = $1 and message_id = $2`,
		session, id).Scan(&tries)
	return tries, err
}

// countTry counts one more try at id, a message's or its file's (mediaTry), and
// answers how many there have been.
func (m *Manager) countTry(session, id string) (tries int, err error) {
	if err := m.store.DB.QueryRow(`
		insert into bridge_intake_tries (address, message_id, tries, at) values ($1, $2, 1, $3)
		on conflict (address, message_id) do update set tries = bridge_intake_tries.tries + 1
		returning tries`,
		session, id, time.Now().UnixMilli()).Scan(&tries); err != nil {
		return 0, err
	}
	m.tries.note(session, id, true)
	return tries, nil
}

// forgetTry forgets the tries counted at id, if there were any.
func (m *Manager) forgetTry(session, id string) {
	if !m.tries.failed(session, id) {
		return
	}
	if _, err := m.store.DB.Exec(`
		delete from bridge_intake_tries where address = $1 and message_id = $2`, session, id); err != nil {
		m.log.Warnf("Forget the tries of message %s for %s failed: %v", id, session, err)
		return
	}
	m.tries.note(session, id, false)
}

// uncountTry takes back the last try counted at id, which was none.
func (m *Manager) uncountTry(session, id string) {
	taken, err := m.store.DB.Exec(`
		update bridge_intake_tries set tries = tries - 1
		where address = $1 and message_id = $2 and tries > 1`, session, id)
	if err != nil {
		m.log.Warnf("Take back a try of message %s for %s failed: %v", id, session, err)
		return
	}
	if n, _ := taken.RowsAffected(); n == 0 {
		m.forgetTry(session, id)
	}
}

// ACKED_RETRY is the wait before each try again of an event WhatsApp was told
// of before the handler ran: a receipt, a group's notification (its change, the
// account joining it, its picture), a channel the account came into, a call, a
// change to the account's view of a chat (app state) and a block. Nothing brings
// one back once the handler gives up, so it is tried again here, briefly, on the
// event loop.
var ACKED_RETRY = []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second}

// ackedBefore answers whether whatsmeow acknowledges evt to WhatsApp whatever
// the handler answers (a receipt and a notification on arrival, unless
// SynchronousAck; a call on arrival; app state once its patches are fetched, and
// a blocklist, the handler's answer unread), and what its loss would be: when it
// happened, how many lines, in which chats.
func (m *Manager) ackedBefore(session *Session, evt any) (lost loss, acked bool) {
	var (
		at    time.Time
		count = 1
		chat  string
	)
	switch v := evt.(type) {
	case *events.Receipt:
		at, count = v.Timestamp, len(v.MessageIDs)
		chat = conversationOf(session, v.MessageSource)
	case *events.GroupInfo:
		at, chat = v.Timestamp, v.JID.ToNonAD().String()
	case *events.JoinedGroup:
		at, chat = v.GroupCreated, v.JID.ToNonAD().String()
	case *events.NewsletterJoin:
		at, chat = v.ThreadMeta.CreationTime.Time, v.ID.ToNonAD().String()
	case *events.Picture:
		if v.JID.Server != types.GroupServer {
			return lost, false // a person's: a profile read again, no line of any chat
		}
		at, chat = v.Timestamp, v.JID.ToNonAD().String()
	case *events.CallOffer, *events.CallAccept, *events.CallTerminate, *events.CallReject, *events.CallOfferNotice,
		*events.Blocklist, *events.AppState, *events.Archive, *events.Mute, *events.Pin, *events.MarkChatAsRead,
		*events.ClearChat, *events.DeleteChat, *events.LabelAssociationChat, *events.Star:
		return m.roomLoss(session, evt), true
	default:
		return lost, false
	}
	at = changedAt(at)
	lost = loss{from: at, to: at, count: count}
	if chat == "" {
		lost.anyChat = true
	}
	lost.chat(chat)
	return lost, true
}

// roomLoss is the loss of the room lines evt says that the rule admits: each in
// its chat, at its time. A line the rule refuses is no item, so no loss, and its
// chat is not named; one it cannot judge is counted. Lines that do not even
// shape may be in any chat.
func (m *Manager) roomLoss(session *Session, evt any) (lost loss) {
	defer func() {
		if recover() != nil {
			now := changedAt(time.Time{})
			lost = loss{from: now, to: now, count: 1, anyChat: true}
		}
	}()
	for _, room := range roomLines(session, evt) {
		if verdict, err := m.judgeChat(session, addressJID(room.Address), types.JID{}, lineTraffic); err == nil && !verdict.admits() {
			continue
		}
		at, _ := time.Parse(time.RFC3339, room.Timestamp)
		at = changedAt(at)
		lost.span(at, at)
		lost.count++
		lost.chat(room.Address)
	}
	if lost.count == 0 {
		now := changedAt(time.Time{})
		lost.span(now, now)
	}
	return lost
}

// conversationOf is the chat a receipt or a message names, "" when even that
// does not read.
func conversationOf(session *Session, source types.MessageSource) (chat string) {
	defer func() {
		if recover() != nil {
			chat = ""
		}
	}()
	return conversationAddressFor(session, source)
}

// retryAcked tries again an event WhatsApp was already told of, whose first try
// failed with err, and when none takes says so with a gap of cause "intake"
// naming its chat: it is lost, but never in silence. It answers true either way,
// since nothing would come back for it.
func (m *Manager) retryAcked(session *Session, evt any, err error, lost loss) bool {
	waits := ACKED_RETRY
	if m.ackedRetry != nil {
		waits = m.ackedRetry
	}
	for _, wait := range waits {
		m.log.Warnf("Handle %T for %s failed, again in %s: %v", evt, session.key(), wait, err)
		time.Sleep(wait)
		if err = m.handleSafely(session, evt); err == nil {
			return true
		}
	}
	if gerr := m.writeGap(session, lost.extra(gapIntake)); gerr != nil {
		m.log.Errorf("%T for %s lost after %d tries, and its gap with it: %v (%v)", evt, session.key(), len(waits)+1, err, gerr)
		return true
	}
	m.log.Errorf("%T for %s lost after %d tries, said with a gap: %v", evt, session.key(), len(waits)+1, err)
	return true
}

// REDELIVER_PROBE is how often a session that left an event unhandled tries
// whether the store takes its writes again (and its rule reads), to reconnect
// once it does.
const REDELIVER_PROBE = 30 * time.Second

// owesRedelivery is an event left unhandled: WhatsApp delivers it again, but only
// on the session's next connection, which may be days away. So once the store
// takes the session's writes again, the session reconnects, once: one reconnect
// for each recovery, never one per failure, and none while the store still
// refuses. A manager with no probe interval (one a test builds by hand) leaves
// it to the next connection.
func (m *Manager) owesRedelivery(session *Session) {
	if m.redelivery <= 0 || !session.redeliver.CompareAndSwap(false, true) {
		return // one prober a session, and what fails meanwhile rides its reconnect
	}
	go m.awaitRecovery(session)
}

func (m *Manager) awaitRecovery(session *Session) {
	for {
		time.Sleep(m.redelivery)
		if !m.holds(session) {
			session.redeliver.Store(false)
			return
		}
		if err := m.intakeTakes(session); err != nil {
			m.log.Warnf("The store still refuses %s's intake: %v", session.key(), err)
			continue
		}
		// a failure from here on is another recovery's
		session.redeliver.Store(false)
		m.log.Infof("The store takes %s's intake again: reconnecting once, for WhatsApp to deliver what it holds", session.key())
		if session.Client != nil {
			session.Client.Disconnect()
		}
		if err := m.connectSession(session); err != nil {
			m.log.Errorf("Reconnect %s failed: %v", session.key(), err)
		}
		return
	}
}

// intakeTakes answers whether the session's intake would be written now: its
// rule reads, and a row goes into the table its items go to, written and taken
// back in one transaction, so that nothing is left and nobody reads it.
func (m *Manager) intakeTakes(session *Session) error {
	ctx := context.Background()
	key := session.key().String()
	if _, err := m.store.Filter(ctx, key); err != nil {
		return err
	}
	table := "bridge_outbox"
	if session.delivery().streamed() {
		table = "bridge_stream"
	}
	tx, err := m.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id int64
	if err := tx.QueryRowContext(ctx, `insert into `+table+` (address, kind, payload, queued_at)
		values ($1, 'probe', '{}', $2) returning id`, key, time.Now().UnixMilli()).Scan(&id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `delete from `+table+` where id = $1`, id); err != nil {
		return err
	}
	return tx.Commit()
}

// handleSafely handles evt, a panic being one more way it failed: whatsmeow
// recovers a handler's panic as a success, which would acknowledge a message
// nothing was written of.
func (m *Manager) handleSafely(session *Session, evt any) (err error) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Errorf("Handling %T for %s panicked: %v\n%s", evt, session.key(), r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return m.handle(session, evt)
}

// writeGap writes a gap word where the session's traffic goes (writeWord).
func (m *Manager) writeGap(session *Session, extra map[string]any) error {
	return m.writeWord(session, session.word("gap", extra))
}

// writeWord writes a word where the session's traffic goes, as surely as its
// batches, in its place among them: in its stream, or in the outbox for its
// receiver.
func (m *Manager) writeWord(session *Session, word SessionEvent) error {
	how := session.delivery()
	if how.streamed() {
		return how.receiver.PostSessionEvent(word)
	}
	return m.outbox.QueueWord(session.key().String(), how.base, word)
}

// deliver is how a batch said live leaves: for the session's consumer
// (Outbox.Deliver) or, while WhatsApp drains the queue it kept for the session, into
// the hold with the rest of what is said meanwhile. The queue is ONE arrival, however
// much it holds: everything said while the host slept lands at once, and posted line
// by line it reads to the consumer as a conversation happening now — a wake per
// message, each turn answering the backlog as it grows — and an edit, a revoke or a
// receipt comes before the message it acts on. History is no part of it: it is
// delivered as it is imported.
func (m *Manager) deliver(session *Session, batch WebhookBatch) error {
	if held, err := m.holdOffline(session, batch); held {
		return err
	}
	return m.outbox.Deliver(session, batch)
}

// holdOffline keeps a batch back while WhatsApp drains the queue it kept for the
// session, answering whether it took it. It is written to bridge_held as it arrives,
// so a restart mid-drain loses none (the next one releases them): its messages as a
// bridge up to v0.4.1 kept them, which held nothing else, and the rest of it beside.
func (m *Manager) holdOffline(session *Session, batch WebhookBatch) (bool, error) {
	session.offlineMu.Lock()
	defer session.offlineMu.Unlock()
	if !session.draining {
		return false, nil
	}
	messages, err := json.Marshal(batch.Messages)
	if err != nil {
		return true, err
	}
	batch.Messages = nil
	rest, err := json.Marshal(batch)
	if err != nil {
		return true, err
	}
	_, err = m.store.DB.Exec(`
		insert into bridge_held (address, payload, rest, queued_at) values ($1, $2, $3, $4)`,
		session.key().String(), string(messages), string(rest), time.Now().UnixMilli())
	return true, err
}

// add puts what another batch of the session says after what this one does, feed by
// feed. A consumer reads a batch's messages before what acts on them.
func (b *WebhookBatch) add(next WebhookBatch) {
	b.Messages = append(b.Messages, next.Messages...)
	b.Statuses = append(b.Statuses, next.Statuses...)
	b.Contacts = append(b.Contacts, next.Contacts...)
	b.Rooms = append(b.Rooms, next.Rooms...)
	b.Edits = append(b.Edits, next.Edits...)
	b.Revokes = append(b.Revokes, next.Revokes...)
	b.Typing = append(b.Typing, next.Typing...)
	b.ChatSeen = append(b.ChatSeen, next.ChatSeen...)
}

// lines is how many things b says, whatever they are.
func (b *WebhookBatch) lines() int {
	return len(b.Messages) + len(b.Statuses) + len(b.Contacts) + len(b.Rooms) +
		len(b.Edits) + len(b.Revokes) + len(b.Typing) + len(b.ChatSeen)
}

// take takes the first n lines out of b, as a batch like it, in the order a consumer
// reads them: the names and the messages before what acts on them.
func (b *WebhookBatch) take(n int) WebhookBatch {
	first := *b
	first.Contacts, b.Contacts = cut(b.Contacts, &n)
	first.Messages, b.Messages = cut(b.Messages, &n)
	first.Rooms, b.Rooms = cut(b.Rooms, &n)
	first.Edits, b.Edits = cut(b.Edits, &n)
	first.Revokes, b.Revokes = cut(b.Revokes, &n)
	first.Statuses, b.Statuses = cut(b.Statuses, &n)
	first.Typing, b.Typing = cut(b.Typing, &n)
	first.ChatSeen, b.ChatSeen = cut(b.ChatSeen, &n)
	return first
}

// cut cuts a list after its first n, less when it has fewer, and takes them off n.
func cut[T any](list []T, n *int) (first, rest []T) {
	at := min(*n, len(list))
	*n -= at
	return list[:at], list[at:]
}

// flushOffline ends the hold and posts everything held for the session together
// (releaseHeld). A release that fails keeps holding, and tries again after DRAIN_GRACE.
func (m *Manager) flushOffline(session *Session) error {
	session.offlineMu.Lock()
	defer session.offlineMu.Unlock()
	if err := m.releaseHeld(session); err != nil {
		m.log.Errorf("Release the queue held for %s failed, trying again in %s: %v", session.key(), DRAIN_GRACE, err)
		time.AfterFunc(DRAIN_GRACE, func() { _ = m.flushOffline(session) })
		return err
	}
	session.draining = false
	return nil
}

// releaseHeld posts everything held for the session so far together, as one batch when
// one carries it (Outbox.Deliver): the whole queue is one arrival. Held rows a previous
// process left are part of it. The rows go only once all of it is written. Its caller has
// offlineMu.
func (m *Manager) releaseHeld(session *Session) error {
	key := session.key().String()
	rows, err := m.store.DB.Query(`select id, payload, rest from bridge_held where address = $1 order by id`, key)
	if err != nil {
		return err
	}
	var (
		whole = WebhookBatch{OrganizationAddress: session.Address}
		held  int
		last  int64
	)
	for rows.Next() {
		var (
			messages, rest string
			batch          WebhookBatch
		)
		if err := rows.Scan(&last, &messages, &rest); err != nil {
			rows.Close()
			return err
		}
		if err := errors.Join(json.Unmarshal([]byte(rest), &batch), json.Unmarshal([]byte(messages), &batch.Messages)); err != nil {
			m.log.Errorf("A held row of %s does not read, dropping it: %v", key, err)
			continue
		}
		whole.add(batch)
		held++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	if held > 0 {
		m.log.Infof("Queue drained for %s — posting %d message(s), and what was said of them, together", key, len(whole.Messages))
		if err := m.outbox.Deliver(session, whole); err != nil {
			return err
		}
	}
	if last > 0 {
		if _, err := m.store.DB.Exec(`delete from bridge_held where address = $1 and id <= $2`, key, last); err != nil {
			// posted again on the next release; the consumer upserts, so twice is once
			m.log.Errorf("Drop the held rows of %s failed: %v", key, err)
		}
	}
	return nil
}

// keepHistorySync keeps a history sync's notification (what the blob is and how
// to fetch it) before the message carrying it is acknowledged, with the history
// the pairing asked for, and has it imported from there. Fetched and posted while
// the handler waits, a sync of thousands of messages would hold up every event
// behind it; fetched after the receipt with nothing kept, a restart lost it.
func (m *Manager) keepHistorySync(session *Session, notif *waE2E.HistorySyncNotification) error {
	data, err := proto.Marshal(notif)
	if err != nil {
		return err
	}
	noHistory, since := 0, int64(0)
	if session.history.None {
		noHistory = 1
	}
	if !session.history.Since.IsZero() {
		since = session.history.Since.UnixMilli()
	}
	if _, err := m.store.DB.Exec(`
		insert into bridge_history_pending (address, notification, no_history, since, queued_at)
		values ($1, $2, $3, $4, $5)`,
		session.key().String(), data, noHistory, since, time.Now().UnixMilli()); err != nil {
		return err
	}
	m.importHistory(session)
	return nil
}

// importHistory imports the session's kept history syncs, oldest first, one
// importer at a time; a call while one runs has it look again before it stops.
func (m *Manager) importHistory(session *Session) {
	session.importAgain.Store(true)
	if !session.importing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		stopped := 0 // in a row
		for {
			for session.importAgain.Swap(false) {
				err := m.importPending(session)
				if err == nil {
					stopped = 0
					continue
				}
				// nothing is owed by WhatsApp: what is left is in the store
				wait := m.historyWait(stopped)
				stopped++
				m.log.Errorf("Import the history kept for %s stopped at the store, again in %s: %v", session.key(), wait, err)
				time.Sleep(wait)
				session.importAgain.Store(true)
			}
			session.importing.Store(false)
			if !session.importAgain.Load() || !session.importing.CompareAndSwap(false, true) {
				return
			}
		}
	}()
}

// pendingHistory is a history sync kept for import.
type pendingHistory struct {
	id       int64
	notif    waE2E.HistorySyncNotification
	ask      HistoryAsk
	tries    int
	queuedAt time.Time
	unread   error
	// what it holds, once fetched
	data *waHistorySync.HistorySync
}

func (m *Manager) nextPendingHistory(key string) (*pendingHistory, error) {
	var (
		row             pendingHistory
		data            []byte
		noHistory       int
		since, queuedAt int64
	)
	err := m.store.DB.QueryRow(`
		select id, notification, no_history, since, tries, queued_at from bridge_history_pending
		where address = $1 order by id limit 1`, key,
	).Scan(&row.id, &data, &noHistory, &since, &row.tries, &queuedAt)
	if err != nil {
		return nil, err
	}
	row.ask.None = noHistory != 0
	if since != 0 {
		row.ask.Since = time.UnixMilli(since)
	}
	row.queuedAt = time.UnixMilli(queuedAt)
	row.unread = proto.Unmarshal(data, &row.notif)
	return &row, nil
}

// importOne fetches a kept history sync and posts what its ask admits, answering
// whether it was fetched. A panic is one more way it failed, counted as a try:
// in the importer's own goroutine it would take the bridge down.
func (m *Manager) importOne(ctx context.Context, session *Session, row *pendingHistory) (fetched bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Errorf("Importing history for %s panicked: %v\n%s", session.key(), r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	if row.unread != nil {
		return false, row.unread
	}
	history := &events.HistorySync{Notification: &row.notif}
	data, held, err := m.fetchHistory(ctx, session, row)
	defer held.leave()
	if err != nil {
		return false, err
	}
	history.Data, row.data = data, data
	return true, m.handleHistorySync(session, history, row.ask)
}

// historyLoss is the gap a history sync let go leaves. Fetched, it names what its
// import would have posted: the chats of the conversations the ask and the rule
// admit (one the rule could not judge among them), how many of their messages,
// and when they were sent. Never fetched, what it held is not known: from its
// oldest message, as its notification says, to when it was kept, in any chat,
// with no count.
func (m *Manager) historyLoss(session *Session, row *pendingHistory) map[string]any {
	if row.data == nil {
		from := row.queuedAt
		if oldest := row.notif.GetOldestMsgInChunkTimestampSec(); oldest > 0 {
			from = time.Unix(int64(oldest), 0)
		}
		return map[string]any{
			"cause": gapIntake,
			"from":  from.UTC().Format(time.RFC3339),
			"to":    row.queuedAt.UTC().Format(time.RFC3339),
		}
	}
	var lost loss
	for _, conversation := range row.data.GetConversations() {
		chat, err := types.ParseJID(conversation.GetID())
		if err != nil || chat == types.StatusBroadcastJID {
			continue
		}
		alt := conversationAlt(conversation, chat)
		if verdict, err := m.judgeChat(session, chat, alt, lineTraffic); err == nil && !verdict.admits() {
			continue
		}
		count := 0
		for _, msg := range conversation.GetMessages() {
			at := time.Unix(int64(msg.GetMessage().GetMessageTimestamp()), 0)
			if !row.ask.posts(at) {
				continue
			}
			lost.span(at, at)
			count++
		}
		if count == 0 {
			continue
		}
		lost.count += count
		if chatByJID(types.MessageSource{Chat: chat}) {
			lost.chat(chat.ToNonAD().String())
		} else {
			lost.chat(canonicalUser(session, chat.ToNonAD(), alt))
		}
	}
	if lost.from.IsZero() {
		lost.span(row.queuedAt, row.queuedAt)
	}
	return lost.extra(gapIntake)
}

// letHistoryGo says with a gap of cause "intake" each history sync the session
// kept and had yet to import, and drops it: what a replaced pairing owed a
// consumer the new pairing does not reach. One whose gap does not write is kept,
// for the new pairing to import.
func (m *Manager) letHistoryGo(session *Session) {
	key := session.key().String()
	for {
		row, err := m.nextPendingHistory(key)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				m.log.Errorf("Read the history kept for %s failed: %v", key, err)
			}
			return
		}
		if err := m.writeGap(session, m.historyLoss(session, row)); err != nil {
			m.log.Errorf("History sync for %s not imported, and its gap with it: %v", key, err)
			return
		}
		m.log.Warnf("History sync for %s let go with a gap: its pairing was replaced for another consumer", key)
		if _, err := m.store.DB.Exec(`delete from bridge_history_pending where id = $1`, row.id); err != nil {
			m.log.Errorf("Drop the history kept for %s failed: %v", key, err)
			return
		}
	}
}

// unwrittenLoss is what the tries kept under a session's key stand for: messages
// its device failed to write and left for WhatsApp to deliver again, which a
// device replaced never is. One let go was said already. Their chats are not kept, so
// the loss may be in any chat; count is 0 when there are none.
func (m *Manager) unwrittenLoss(ctx context.Context, key string) (loss, error) {
	var (
		count    int
		from, to sql.NullInt64
	)
	// a message whose file the process stopped over may have a row for each
	if err := m.store.DB.QueryRowContext(ctx, `
		select count(*), min(at), max(at) from bridge_intake_tries tried where address = $1 and tries < $3
		and not exists (select 1 from bridge_intake_tries other
			where other.address = tried.address and tried.message_id = $2 || other.message_id)`, key, mediaTry(""), INTAKE_TRIES,
	).Scan(&count, &from, &to); err != nil {
		return loss{}, err
	}
	lost := loss{count: count, anyChat: true}
	if from.Valid && from.Int64 > 0 {
		lost.span(time.UnixMilli(from.Int64), time.UnixMilli(to.Int64))
	}
	return lost, nil
}

// importPending fetches and posts the session's kept history syncs until none is
// left, the session is no longer the bridge's, or one cannot be fetched while the
// session is offline (its next connection resumes). One that fails INTAKE_TRIES
// times is let go with a gap of cause "intake". Its try is counted once there is
// room for it, before it is fetched (fetchHistory), and taken back when it was none,
// so a sync the process stops over is let go as well, and one that waits is not. An
// error is the store's, which leaves what is not imported for later.
func (m *Manager) importPending(session *Session) error {
	ctx := context.Background()
	key := session.key().String()
	for m.holds(session) {
		row, err := m.nextPendingHistory(key)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read the next sync: %w", err)
		}

		// one whose last try is counted already never came back from it
		before := row.tries
		tried := before < INTAKE_TRIES
		fetched, err := false, errors.New("the bridge stopped while it imported it")
		if tried {
			fetched, err = m.importOne(ctx, session, row)
			if err != nil && row.tries == before && !errors.Is(err, errStore) {
				// it failed before there was room for it
				if cerr := m.countHistoryTries(row, before+1); cerr != nil {
					err = fmt.Errorf("%w: %v", errStore, cerr)
				}
			}
			if errors.Is(err, errStore) {
				return fmt.Errorf("count the try at a sync: %w", err)
			}
		}
		if err == nil {
			if path := row.notif.GetDirectPath(); m.dropHistory(session, row) && path != "" {
				if err := session.Client.DeleteMedia(ctx, whatsmeow.MediaHistory, path,
					row.notif.GetFileEncSHA256(), row.notif.GetEncHandle()); err != nil {
					m.log.Warnf("Delete the history sync from WhatsApp's server failed: %v", err)
				}
			}
			continue
		}
		if errors.Is(err, errUnjudged) {
			// nothing is wrong with the sync: it waits for its rule, uncounted
			m.uncountHistory(key, row)
			return fmt.Errorf("a sync is held back until its rule reads: %w", err)
		}
		if tried && !fetched && row.unread == nil && !session.Client.IsConnected() {
			m.uncountHistory(key, row)
			m.log.Warnf("History sync for %s not fetched while offline, on the next connection: %v", key, err)
			return nil
		}
		if row.tries < INTAKE_TRIES {
			wait := m.historyWait(row.tries - 1)
			m.log.Errorf("History sync for %s failed (try %d of %d), again in %s: %v", key, row.tries, INTAKE_TRIES, wait, err)
			time.Sleep(wait)
			continue
		}

		if gerr := m.writeGap(session, m.historyLoss(session, row)); gerr != nil {
			m.uncountHistory(key, row) // kept, for another try once the store takes writes
			return fmt.Errorf("a sync failed %d times (%v), and its gap with it: %w", row.tries, err, gerr)
		}
		m.log.Errorf("History sync for %s failed %d times, let go with a gap: %v", key, row.tries, err)
		m.dropHistory(session, row)
	}
	return nil
}

// dropHistory drops a kept history sync that is done with, trying until the store does or
// the session goes: one that is left is imported again, or said to be lost again.
func (m *Manager) dropHistory(session *Session, row *pendingHistory) (dropped bool) {
	for failed := 0; m.holds(session); failed++ {
		_, err := m.store.DB.Exec(`delete from bridge_history_pending where id = $1`, row.id)
		if err == nil {
			return true
		}
		wait := m.historyWait(failed)
		m.log.Errorf("Drop a history sync %s is done with failed, again in %s: %v", session.key(), wait, err)
		time.Sleep(wait)
	}
	return false
}

// countHistoryTries writes how many times a kept history sync was tried.
func (m *Manager) countHistoryTries(row *pendingHistory, tries int) error {
	if _, err := m.store.DB.Exec(`update bridge_history_pending set tries = $2 where id = $1`, row.id, tries); err != nil {
		return err
	}
	row.tries = tries
	return nil
}

// uncountHistory takes back the last try at a kept history sync, which was none:
// one it cannot take back is one try fewer.
func (m *Manager) uncountHistory(key string, row *pendingHistory) {
	if err := m.countHistoryTries(row, row.tries-1); err != nil {
		m.log.Warnf("Take back the try at a history sync for %s failed: %v", key, err)
	}
}
