package main

import (
	"context"
	"database/sql"
	"errors"

	"go.mau.fi/whatsmeow/store"
)

// The devices the bridge linked that no session holds, and is to log out of WhatsApp: a
// new pairing's from before WhatsApp hears it is linked until its session is saved, and
// one a new pairing took the place of (SavePairing). It is written before either, so a
// process that ends before the logout leaves it to the next start, rather than a device
// on the account's phone that nobody reads. A device with no session that is not
// written here is not the bridge's to log out: a logout cannot be undone.

// The owner is whose session the device was to be, whom its keys are sealed for. ending is
// 1 once a start is logging it out.
//
// Beside a v0.5.0 that is still stopping, which holds no Postgres store (hold.go), a start
// may find here a device that one is pairing, before its session is saved. So either the row goes with the save (heldOn) or the
// start takes it (takeUnheld), whichever is first, and the other lets the device be.
const createUnheld = `
	create table if not exists bridge_unheld (
		device_jid text primary key,
		owner      text not null,
		ending     integer not null default 0
	)`

func markUnheldOn(ctx context.Context, db execer, device, owner string) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_unheld (device_jid, owner) values ($1, $2)
		on conflict (device_jid) do update set owner = excluded.owner, ending = 0`, device, owner)
	return err
}

// errEnding is a device another process is logging out: no session may be saved for it.
var errEnding = errors.New("another process is logging the device out")

// heldOn is the device a session's from here on, and not one to log out.
func heldOn(ctx context.Context, tx *sql.Tx, device string) error {
	if _, err := tx.ExecContext(ctx, `delete from bridge_unheld where device_jid = $1 and ending = 0`, device); err != nil {
		return err
	}
	var ending int
	if err := tx.QueryRowContext(ctx, `select count(*) from bridge_unheld where device_jid = $1`, device).Scan(&ending); err != nil {
		return err
	}
	if ending > 0 {
		return errEnding
	}
	return nil
}

// takeUnheld answers whether the device is still one to log out, and has no session saved
// for it from here on.
func (s *Store) takeUnheld(ctx context.Context, device string) (bool, error) {
	taken, err := s.DB.ExecContext(ctx, `update bridge_unheld set ending = 1 where device_jid = $1`, device)
	if err != nil {
		return false, err
	}
	n, err := taken.RowsAffected()
	return n > 0, err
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

// endUnheld logs out a device an earlier process left to be, once it is connected, unless
// a session was saved for it meanwhile. One whose keys do not open is left to the next
// start. An error ends this one (keyring.open).
func (m *Manager) endUnheld(ctx context.Context, device *store.Device, owner string) error {
	switch err := m.store.keys.open(ctx, device, owner); {
	case errors.Is(err, errKeysUnavailable):
		m.log.Errorf("Device %s, which no session holds, is not logged out, again on the next start: %v", device.ID, err)
		return nil
	case err != nil:
		return err
	}
	jid := device.ID.String() // a device the phone removed has none, once it connects
	session := &Session{Client: newClient(device, m.log.Sub("client/unheld")), OrganizationID: owner}
	m.unlinking.Go(func() {
		if err := m.connectSession(session); err != nil {
			m.log.Warnf("Connect the device %s, to log it out, failed, again on the next start: %v", jid, err)
			return
		}
		session.Client.WaitForConnection(m.unlinkWithin())
		taken, err := m.store.takeUnheld(context.Background(), jid)
		switch {
		case err != nil:
			m.log.Warnf("Read whether the device %s is to log out failed, again on the next start: %v", jid, err)
		case !taken:
			m.log.Infof("The device %s has a session by now, and is not logged out", jid)
		default:
			m.logOut(session)
			return
		}
		session.Client.Disconnect()
	})
	return nil
}
