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

// PUSH_WAIT is how long a consumer is given to answer a post: it fetches the files
// the post names first, and a file alone may take it FILE_READ_TIMEOUT. One that
// hangs for as long holds its own session and no other.
const PUSH_WAIT = 15 * time.Minute

// pushHTTP posts to the consumers, each post under its own deadline (PUSH_WAIT). A
// redirect is an answer as any other that is no 2xx: the bearer goes where the
// pairing said and nowhere else.
var pushHTTP = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// pushes is the sessions whose streams the bridge posts, one lane each, by session key.
type pushes struct {
	mu     sync.Mutex
	lanes  map[string]*pushLane
	closed bool
}

// pushLane posts one session's stream to one address.
type pushLane struct {
	url  string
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

// pushTo has the stream of key posted to url from now on, and to no other address: a
// post still under way to another is given up, its items owed to this one. With no
// url nothing is posted: the session's consumer pulls.
func (m *Manager) pushTo(key, url string) {
	m.pushes.mu.Lock()
	defer m.pushes.mu.Unlock()
	before := m.pushes.lanes[key]
	if before != nil {
		if before.url == url {
			return
		}
		before.stop()
		delete(m.pushes.lanes, key)
	}
	if url == "" || m.pushes.closed {
		return
	}
	ctx, stop := context.WithCancel(context.Background())
	lane := &pushLane{url: url, stop: stop, over: make(chan struct{})}
	if m.pushes.lanes == nil {
		m.pushes.lanes = make(map[string]*pushLane)
	}
	m.pushes.lanes[key] = lane
	go func() {
		defer close(lane.over)
		if before != nil {
			<-before.over // one post at a time
		}
		m.push(ctx, key, url)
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
	for key, url := range pushed {
		m.pushTo(key, url)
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

// push reads the stream of key as a consumer that pulls does, and posts each answer to
// url: one it takes is acknowledged by the next read, and one it does not is posted
// again from the oldest item owed, after DELIVERY_BACKOFF. It returns once ctx is
// done, or once the stream owes nothing and no session feeds it.
func (m *Manager) push(ctx context.Context, key, url string) {
	taken, failed := "", 0
	for {
		answer, err := m.pulled(ctx, key, taken, STREAM_LIMIT, STREAM_WAIT)
		if ctx.Err() != nil {
			return
		}
		ended := false
		switch {
		case err != nil:
		case len(answer.Items) == 0:
			ended, err = m.endPush(ctx, key)
		default:
			err = postAnswer(ctx, url, m.openbsp.token, answer)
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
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

// Pushes is where each stream is posted, by session key.
func (s *Store) Pushes(ctx context.Context) (map[string]string, error) {
	rows, err := s.DB.QueryContext(ctx, `select session, url from bridge_pushes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pushed := make(map[string]string)
	for rows.Next() {
		var key, url string
		if err := rows.Scan(&key, &url); err != nil {
			return nil, err
		}
		pushed[key] = url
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

// savePushOn keeps where the pairing of device has its session's stream posted, "" for
// one that is pulled.
func savePushOn(ctx context.Context, db execer, key, device, url string) error {
	if url == "" {
		_, err := db.ExecContext(ctx, `delete from bridge_pushes where session = $1`, key)
		return err
	}
	_, err := db.ExecContext(ctx, `
		insert into bridge_pushes (session, device_jid, url) values ($1, $2, $3)
		on conflict (session) do update set device_jid = excluded.device_jid, url = excluded.url`, key, device, url)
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
