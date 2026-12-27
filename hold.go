package main

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// A SQLite store is one process's, and its own user's. Two bridges on one would each
// connect every session, and WhatsApp would have them take each other's place; and what
// is in it is people's names and messages, whether or not its keys are sealed.

// HOLD_RETRY is how often a process in standby tries the hold again.
var HOLD_RETRY = 2 * time.Second

// holdStore has this process hold the SQLite store databaseURL names, before anything of
// it is opened: an exclusive lock on a file beside it, `<path>.lock`, which the kernel
// lets go when the process ends, however it ends. While another process holds it, one
// that is still stopping, holdStore waits, saying so, until ctx ends: its error is then
// ctx's, and no other. The lock file is never removed, since a process that waits may
// have it open. A disk that has no locks does not keep the bridge from starting.
//
// Postgres has none: a lock there is a connection's, which a pooler in transaction mode
// does not keep, and WhatsApp says who took a session's place (events.StreamReplaced).
func holdStore(ctx context.Context, databaseURL string, log waLog.Logger) (release func(), err error) {
	release = func() {}
	if !isSQLite(databaseURL) {
		return release, nil
	}
	path := sqlitePath(databaseURL)
	if path == "" {
		return release, nil
	}
	file, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		log.Warnf("Lock the store failed, starting without: %v", err)
		return release, nil
	}
	var since, said time.Time
	for {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			if !since.IsZero() {
				log.Infof("Holding the store, after %s", time.Since(since).Round(time.Second))
			}
			return func() { file.Close() }, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			log.Warnf("Lock the store failed, starting without: %v", err)
			file.Close()
			return release, nil
		}
		if since.IsZero() {
			since = time.Now()
		}
		if time.Since(said) >= time.Minute {
			log.Warnf("Standby: another process holds the store; this one starts once it lets go")
			said = time.Now()
		}
		select {
		case <-ctx.Done():
			file.Close()
			return release, ctx.Err()
		case <-time.After(HOLD_RETRY):
		}
	}
}

// ownStore keeps the SQLite store at path for the bridge's own user to read, whatever
// umask it was started with: every file made from here on, and those an earlier bridge
// left for others to read. SQLite gives its -wal and -shm, which it makes whenever it
// needs them, the mode of the database. One whose mode this user may not change stays as
// it is.
func ownStore(path string, log waLog.Logger) {
	syscall.Umask(0o077)
	if path == "" {
		return
	}
	for _, name := range []string{path, path + "-wal", path + "-shm"} {
		file, err := os.Stat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err == nil && file.Mode().Perm()&0o077 != 0 {
			err = os.Chmod(name, 0o600)
		}
		if err != nil {
			log.Warnf("Keep %s for its own user to read failed, starting with it as it is: %v", name, err)
		}
	}
}

// sqlitePath is the file a SQLite DSN names, "" for an in-memory database.
func sqlitePath(databaseURL string) string {
	dsn := strings.TrimPrefix(strings.TrimPrefix(databaseURL, "sqlite3:"), "sqlite:")
	path, query, _ := strings.Cut(strings.TrimPrefix(dsn, "file:"), "?")
	path = strings.TrimPrefix(path, "//")
	if path == ":memory:" || strings.Contains(query, "mode=memory") {
		return ""
	}
	return path
}
