package main

import (
	"context"
	"encoding/hex"
	"slices"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// whatsmeow writes some of what a session hears itself: a message's plaintext goes into
// its buffer before the handler is told of the message, and the account's marks on its
// chats, and its names for people, into tables of its own. When the store refuses such a
// write, whatsmeow logs it, and says nothing to the handler. So the bridge hears it from
// the store, as an event it could not handle, and goes on as with any other: a message is
// owed again (handleEvent), and what WhatsApp was told of is tried again (retryAcked).

// toldStore is a device's store that tells its session of what whatsmeow could not
// write.
type toldStore struct {
	store.AllSessionSpecificStores
	manager *Manager
	device  *store.Device
}

// told is stores, those of a device a session of the manager's may have, told of
// (keyring.initialize).
func (m *Manager) told(device *store.Device, stores store.AllSessionSpecificStores) store.AllSessionSpecificStores {
	return &toldStore{AllSessionSpecificStores: stores, manager: m, device: device}
}

// sessionOf is the session that has device, one still being paired among them, nil when
// none does.
func (m *Manager) sessionOf(device *store.Device) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, session := range m.sessions {
		if session.Client != nil && session.Client.Store == device {
			return session
		}
	}
	for _, pending := range m.pending {
		if pending.Session.Client != nil && pending.Session.Client.Store == device {
			return pending.Session
		}
	}
	return nil
}

// tell has the device's session handle evt in its turn. whatsmeow is not kept waiting
// for it: it may be in the transaction the write was part of.
func (s *toldStore) tell(evt any) {
	if session := s.manager.sessionOf(s.device); session != nil {
		go s.manager.handleEvent(session, evt)
	}
}

// unbuffered is a message whatsmeow could not write into its buffer, or look for there.
// WhatsApp is not told of it, so it is owed again, as one the handler could not write is.
// Of what it says only the hash of its ciphertext is known, the same at each delivery.
type unbuffered struct {
	hash string
	err  error
}

func (s *toldStore) buffered(hash [32]byte, err error) error {
	if err != nil {
		s.tell(&unbuffered{hash: hex.EncodeToString(hash[:]), err: err})
	}
	return err
}

func (s *toldStore) GetBufferedEvent(ctx context.Context, hash [32]byte) (*store.BufferedEvent, error) {
	event, err := s.AllSessionSpecificStores.GetBufferedEvent(ctx, hash)
	if err == nil && event != nil && event.Plaintext == nil {
		s.handled(hash) // before, and has come again
	}
	return event, s.buffered(hash, err)
}

func (s *toldStore) PutBufferedEvent(ctx context.Context, hash [32]byte, plaintext []byte, at time.Time) error {
	return s.buffered(hash, s.AllSessionSpecificStores.PutBufferedEvent(ctx, hash, plaintext, at))
}

// ClearBufferedEventPlaintext is what whatsmeow does with a message once it is handled.
func (s *toldStore) ClearBufferedEventPlaintext(ctx context.Context, hash [32]byte) error {
	s.handled(hash)
	return s.AllSessionSpecificStores.ClearBufferedEventPlaintext(ctx, hash)
}

// handled forgets the tries a message handled took.
func (s *toldStore) handled(hash [32]byte) {
	if session := s.manager.sessionOf(s.device); session != nil {
		s.manager.forgetTry(session.key().String(), hex.EncodeToString(hash[:]))
	}
}

// unmarked is what the store refused whatsmeow of the account's view: a mark on a chat, a
// name for a person, or the look for how far the view is synced.
type unmarked struct {
	again func() error
}

// marked does what whatsmeow asks of the store for the account's view. WhatsApp was told
// of the change already, and whatsmeow goes on past what the store refuses, so it is tried
// again while whatsmeow waits, as any change to the view is, and said with a gap when none
// takes (retryAcked). It is outside any transaction, and done over whatever was done of it.
// It is done though the caller is gone: whatsmeow has noted the change as synced.
func (s *toldStore) marked(ctx context.Context, do func(context.Context) error) (err error) {
	ctx = context.WithoutCancel(ctx)
	if err = do(ctx); err == nil {
		return nil
	}
	if session := s.manager.sessionOf(s.device); session != nil {
		now := time.Now()
		again := func() error { err = do(ctx); return err }
		s.manager.retryAcked(session, &unmarked{again}, err, loss{from: now, to: now, count: 1, anyChat: true})
	}
	return err
}

func (s *toldStore) GetAppStateVersion(ctx context.Context, name string) (version uint64, hash [128]byte, err error) {
	err = s.marked(ctx, func(ctx context.Context) (err error) {
		version, hash, err = s.AllSessionSpecificStores.GetAppStateVersion(ctx, name)
		return err
	})
	return version, hash, err
}

func (s *toldStore) PutMutedUntil(ctx context.Context, chat types.JID, until time.Time) error {
	return s.marked(ctx, func(ctx context.Context) error {
		return s.AllSessionSpecificStores.PutMutedUntil(ctx, chat, until)
	})
}

func (s *toldStore) PutPinned(ctx context.Context, chat types.JID, pinned bool) error {
	return s.marked(ctx, func(ctx context.Context) error {
		return s.AllSessionSpecificStores.PutPinned(ctx, chat, pinned)
	})
}

func (s *toldStore) PutArchived(ctx context.Context, chat types.JID, archived bool) error {
	return s.marked(ctx, func(ctx context.Context) error {
		return s.AllSessionSpecificStores.PutArchived(ctx, chat, archived)
	})
}

func (s *toldStore) PutContactName(ctx context.Context, user types.JID, firstName, fullName string) error {
	return s.marked(ctx, func(ctx context.Context) error {
		return s.AllSessionSpecificStores.PutContactName(ctx, user, firstName, fullName)
	})
}

func (s *toldStore) PutAllContactNames(ctx context.Context, contacts []store.ContactEntry) error {
	return s.marked(ctx, func(ctx context.Context) error {
		// sqlstore writes over the list it is given, to leave the last name of each person
		return s.AllSessionSpecificStores.PutAllContactNames(ctx, slices.Clone(contacts))
	})
}
