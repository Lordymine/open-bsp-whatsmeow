package main

import (
	"context"

	"go.mau.fi/whatsmeow/store"
)

// The devices the bridge linked that no session holds, and is to log out of WhatsApp: a
// new pairing's from before WhatsApp hears it is linked until its session is saved, and
// one a new pairing took the place of (SavePairing). It is written before either, so a
// process that ends before the logout leaves it to the next start, rather than a device
// on the account's phone that nobody reads. A device with no session that is not
// written here is not the bridge's to log out: a logout cannot be undone.

// The owner is whose session the device was to be, whom its keys are sealed for.
const createUnheld = `
	create table if not exists bridge_unheld (
		device_jid text primary key,
		owner      text not null
	)`

func markUnheldOn(ctx context.Context, db execer, device, owner string) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_unheld (device_jid, owner) values ($1, $2)
		on conflict (device_jid) do update set owner = excluded.owner`, device, owner)
	return err
}

// Unheld is the devices to log out, the owner of each by its JID. One the store no
// longer has is not to be any more, nor is one a session holds: a bridge from before
// this table, one the store was rolled back to, may have paired a number again and been
// given its JID.
func (s *Store) Unheld(ctx context.Context) (map[string]string, error) {
	if _, err := s.DB.ExecContext(ctx, `
		delete from bridge_unheld
		where exists (select 1 from bridge_sessions where bridge_sessions.device_jid = bridge_unheld.device_jid)
		or not exists (select 1 from whatsmeow_device where whatsmeow_device.jid = bridge_unheld.device_jid)`); err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `select device_jid, owner from bridge_unheld`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	unheld := make(map[string]string)
	for rows.Next() {
		var device, owner string
		if err := rows.Scan(&device, &owner); err != nil {
			return nil, err
		}
		unheld[device] = owner
	}
	return unheld, rows.Err()
}

// endUnheld logs out a device an earlier process left to be, once it is connected. One
// whose keys do not open is left to the next start.
func (m *Manager) endUnheld(ctx context.Context, device *store.Device, owner string) {
	if err := m.store.keys.open(ctx, device, owner); err != nil {
		m.log.Errorf("Device %s, which no session holds, is not logged out, again on the next start: %v", device.ID, err)
		return
	}
	session := &Session{Client: newClient(device, m.log.Sub("client/unheld")), OrganizationID: owner}
	m.unlinking.Go(func() {
		if err := m.connectSession(session); err != nil {
			m.log.Warnf("Connect the device %s, to log it out, failed, again on the next start: %v", device.ID, err)
			return
		}
		m.unlink(session)
	})
}
