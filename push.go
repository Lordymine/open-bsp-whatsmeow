package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Contract 2's push (API.md, Push): the bridge posts to the address a session's
// pairing named what a pull of its stream answers, and takes a 2xx for the next
// pull's cursor. So a session that pushes is one that streams, whose reader is a
// lane here rather than its consumer: the items, their order, their media and what
// becomes of them are the stream's, and none of it is written twice. Contract 1's
// push, which posts each batch and word to a path of its own, is the outbox's.

// PUSH_WAIT is how long a consumer is given to answer a post: it fetches the files the
// post names first, each of which may keep it waiting (MEDIUM_ANSWER) and then take it
// minutes to read (FILE_READ_TIMEOUT). One that hangs for as long holds its own session and
// no other.
const PUSH_WAIT = 15 * time.Minute

// pushHTTP posts to the consumers, each post under its own deadline (PUSH_WAIT). A
// redirect is an answer as any other that is no 2xx: the bearer goes where the
// pairing said and nowhere else.
var pushHTTP = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// posting is where a session's stream is posted, and the most items a post carries. The
// zero value is a stream its consumer pulls.
type posting struct {
	url   string
	limit int
}

// delivery is how a session's traffic reaches its consumer.
type delivery struct {
	// Where every batch, medium and word of the session goes: the stream, or under
	// contract 1's push the consumer itself.
	receiver Receiver
	// The base that contract 1's pairing named (SessionMapping.WebhookURL), "" for
	// OPENBSP_URL.
	base string
	// How the stream is posted.
	posted posting
}

// streamed answers whether the traffic goes to the stream, as all of contract 2's does.
func (d delivery) streamed() bool {
	_, streamed := d.receiver.(*Stream)
	return streamed
}

// name is what a consumer calls it, under either contract.
func (d delivery) name() string {
	if d.streamed() && d.posted.url == "" {
		return deliveryPull
	}
	return deliveryPush
}

// deliveryAsk is what a pairing or an update of a session says of its delivery, Limit nil
// when it says none.
type deliveryAsk struct {
	Delivery   string `json:"delivery"`
	WebhookURL string `json:"webhook_url"`
	Limit      *int   `json:"limit"`
}

// over is the ask with what it leaves unsaid as it is now. A session that is to pull from
// here on has no address, and no limit, to keep; nor does one that contract 1's push has
// delivered so far, which is posted to paths under a base.
func (a deliveryAsk) over(now delivery) deliveryAsk {
	if a.Delivery == "" {
		a.Delivery = now.name()
	}
	if a.Delivery != deliveryPush || now.posted.url == "" {
		return a
	}
	if a.WebhookURL == "" {
		a.WebhookURL = now.posted.url
	}
	if a.Limit == nil {
		a.Limit = &now.posted.limit
	}
	return a
}

// badDelivery is a delivery that cannot be as it is asked, and why.
type badDelivery string

func (b badDelivery) Error() string { return string(b) }

// posting is how a stream is delivered as it is asked, or badDelivery: posted, unless it
// asks to be pulled.
func (a deliveryAsk) posting() (posting, error) {
	switch a.Delivery {
	case "", deliveryPush:
		if !isHTTP(a.WebhookURL) {
			return posting{}, badDelivery("webhook_url is required: the http or https address the session's stream is posted to")
		}
		asked := 0
		if a.Limit != nil {
			asked = *a.Limit
		}
		return posting{url: a.WebhookURL, limit: streamLimit(asked)}, nil
	case deliveryPull:
		if a.WebhookURL != "" || a.Limit != nil {
			return posting{}, badDelivery("a session that pulls names no webhook_url and no limit: nobody is posted to, and each pull has a limit of its own")
		}
		return posting{}, nil
	}
	return posting{}, badDelivery(`delivery must be "push" or "pull"`)
}

// pushes is the sessions whose streams the bridge posts, one lane each, by session key.
type pushes struct {
	mu     sync.Mutex
	lanes  map[string]*pushLane
	closed bool
}

// pushLane posts one session's stream to one address.
type pushLane struct {
	to   posting
	stop context.CancelFunc
	over chan struct{} // closed once it posts nothing more
}

// The device is the one whose pairing named the address: a bridge from before pushes
// pairs a number again and leaves this table as it was (Store.dropPushesLeft).
const createPushes = `
	create table if not exists bridge_pushes (
		session    text primary key,
		device_jid text not null,
		url        text not null
	)`

// pushTo has the stream of key posted as to says from now on, and in no other way: a
// post still under way as before is given up, its items owed to this one. With no
// address nothing is posted: the session's consumer pulls.
func (m *Manager) pushTo(key string, to posting) {
	m.pushes.mu.Lock()
	defer m.pushes.mu.Unlock()
	before := m.pushes.lanes[key]
	if before != nil {
		if before.to == to {
			return
		}
		before.stop()
		delete(m.pushes.lanes, key)
	}
	if to.url == "" || m.pushes.closed {
		return
	}
	ctx, stop := context.WithCancel(context.Background())
	lane := &pushLane{to: to, stop: stop, over: make(chan struct{})}
	if m.pushes.lanes == nil {
		m.pushes.lanes = make(map[string]*pushLane)
	}
	m.pushes.lanes[key] = lane
	go func() {
		defer close(lane.over)
		if before != nil {
			<-before.over // one post at a time
		}
		m.push(ctx, key, to)
	}()
}

// pushing answers whether the stream of key is posted.
func (m *Manager) pushing(key string) bool {
	m.pushes.mu.Lock()
	defer m.pushes.mu.Unlock()
	return m.pushes.lanes[key] != nil
}

// startPushes posts on what an earlier process left, a session it no longer holds
// included: what it owes is owed all the same.
func (m *Manager) startPushes(ctx context.Context) error {
	if err := m.store.dropPushesLeft(ctx); err != nil {
		return err
	}
	pushed, err := m.store.Pushes(ctx)
	if err != nil {
		return err
	}
	for key, to := range pushed {
		m.pushTo(key, to)
	}
	return nil
}

// stopPushes gives up every post under way and returns once none is. What they
// carried is still owed, and the next start posts it.
func (m *Manager) stopPushes() {
	m.pushes.mu.Lock()
	m.pushes.closed = true
	lanes := make([]*pushLane, 0, len(m.pushes.lanes))
	for _, lane := range m.pushes.lanes {
		lane.stop()
		lanes = append(lanes, lane)
	}
	m.pushes.mu.Unlock()
	for _, lane := range lanes {
		<-lane.over
	}
}

// push reads the stream of key as a consumer that pulls does, and posts each answer: one
// it takes is acknowledged by the next read, and one it does not is posted again from the
// oldest item owed, after DELIVERY_BACKOFF. It returns once ctx is done, or once the
// stream owes nothing and no session feeds it.
func (m *Manager) push(ctx context.Context, key string, to posting) {
	taken, failed := "", 0
	for {
		answer, err := m.pulled(ctx, key, taken, to.limit, STREAM_WAIT)
		if ctx.Err() != nil {
			return
		}
		ended := false
		switch {
		case err != nil:
		case len(answer.Items) == 0:
			ended, err = m.endPush(ctx, key)
		default:
			err = postAnswer(ctx, to.url, m.openbsp.token, answer)
		}
		if ended {
			return
		}
		if err == nil {
			taken, failed = answer.Cursor, 0
			continue
		}
		wait := deliveryWait(failed)
		failed++
		m.log.Warnf("Post the stream of %s failed (attempt %d), again in %s: %v", key, failed, wait, err)
		if !awaitWake(ctx.Done(), nil, wait) {
			return
		}
	}
}

// postAnswer posts one answer of a stream, and answers nil when it was taken.
func postAnswer(ctx context.Context, url, token string, answer pullAnswer) error {
	body, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	ctx, done := context.WithTimeout(ctx, PUSH_WAIT)
	defer done()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(plainJSON(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(contractHeader, contractServed)
	req.Header.Set("Content-Type", "application/json")

	resp, err := pushHTTP.Do(req)
	if err != nil {
		return withoutLink(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("the consumer answered %d", resp.StatusCode)
	}
	return nil
}

// endPush forgets where the stream of key is posted once no session feeds it and it
// owes nothing, and answers whether it did. It takes the key's turn: a pairing that
// completes meanwhile writes the address again, and it is not this one's to forget.
func (m *Manager) endPush(ctx context.Context, key string) (ended bool, err error) {
	named, ok := parseSessionKey(key)
	if !ok {
		return false, fmt.Errorf("%q names no session", key)
	}
	defer m.turn(named)()
	if ended, err = m.store.EndPush(ctx, key); ended {
		m.pushes.mu.Lock()
		defer m.pushes.mu.Unlock()
		delete(m.pushes.lanes, key)
	}
	return ended, err
}

// Pushes is how each stream that is posted is, by session key.
func (s *Store) Pushes(ctx context.Context) (map[string]posting, error) {
	rows, err := s.DB.QueryContext(ctx, `select session, url, items from bridge_pushes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pushed := make(map[string]posting)
	for rows.Next() {
		var (
			key string
			to  posting
		)
		if err := rows.Scan(&key, &to.url, &to.limit); err != nil {
			return nil, err
		}
		pushed[key] = to
	}
	return pushed, rows.Err()
}

// dropPushesLeft drops the address of every stream whose session was paired again, to
// be pulled, by a bridge from before pushes, one this store was rolled back to: posted
// there, the stream would never reach the consumer that pulls it.
func (s *Store) dropPushesLeft(ctx context.Context) error {
	_, err := s.DB.ExecContext(ctx, `
		delete from bridge_pushes
		where exists (select 1 from bridge_sessions
			where address || '@' || organization_id = session and delivery = $1)
		and not exists (select 1 from bridge_sessions
			where address || '@' || organization_id = session and bridge_sessions.device_jid = bridge_pushes.device_jid)`,
		deliveryPull)
	return err
}

// savePushOn keeps how the stream of the session on device is posted, or that it is pulled.
func savePushOn(ctx context.Context, db execer, key, device string, to posting) error {
	if to.url == "" {
		_, err := db.ExecContext(ctx, `delete from bridge_pushes where session = $1`, key)
		return err
	}
	_, err := db.ExecContext(ctx, `
		insert into bridge_pushes (session, device_jid, url, items) values ($1, $2, $3, $4)
		on conflict (session) do update set device_jid = excluded.device_jid, url = excluded.url,
			items = excluded.items`, key, device, to.url, to.limit)
	return err
}

// EndPush forgets where the stream of key is posted if nothing feeds it any more and
// nothing in it is owed, and answers whether it did.
func (s *Store) EndPush(ctx context.Context, key string) (bool, error) {
	done, err := s.DB.ExecContext(ctx, `
		delete from bridge_pushes where session = $1
		and not exists (select 1 from bridge_stream where bridge_stream.address = $1)
		and not exists (select 1 from bridge_sessions
			where bridge_sessions.address || '@' || bridge_sessions.organization_id = $1 and delivery = $2)`,
		key, deliveryPull)
	if err != nil {
		return false, err
	}
	n, err := done.RowsAffected()
	return n > 0, err
}
