package main

import (
	"context"
	"encoding/hex"
	"time"

	"go.mau.fi/whatsmeow/store"
)

// whatsmeow writes some of what a session hears itself: a message's plaintext goes into
// its buffer before the handler is told of the message. When the store refuses that
// write, whatsmeow logs it, and says nothing to the handler. So the bridge hears it from
// the store, as an event left unhandled, and goes on as with any other (handleEvent).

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
