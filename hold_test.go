package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// holdsOften has a process in standby try the hold every moment.
func holdsOften(t *testing.T) {
	t.Helper()
	before := HOLD_RETRY
	HOLD_RETRY = 5 * time.Millisecond
	t.Cleanup(func() { HOLD_RETRY = before })
}

// One process at a time holds a store: a second one waits until the first lets it go, or
// until it is told to stop. A bridge that ends with its parent may be ending still when
// the parent's next one starts. Catches two bridges that connect the same sessions.
func TestOneProcessHoldsTheStore(t *testing.T) {
	holdsOften(t)
	url := "file:" + filepath.Join(t.TempDir(), "bridge.db") + "?_pragma=busy_timeout(1)"
	release, err := holdStore(context.Background(), url, waLog.Noop)
	if err != nil {
		t.Fatal(err)
	}

	ctx, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stop()
	if _, err := holdStore(ctx, url, waLog.Noop); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second process beside the first: %v", err)
	}

	held := make(chan func(), 1)
	go func() {
		next, err := holdStore(context.Background(), url, waLog.Noop)
		if err != nil {
			t.Error(err)
		}
		held <- next
	}()
	select {
	case <-held:
		t.Fatal("a second process holds the store beside the first")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case next := <-held:
		next()
	case <-time.After(5 * time.Second):
		t.Fatal("the second process does not hold the store once the first let it go")
	}
}

// What cannot be locked is started without: another user's lock file, or a store that is
// no file. Catches a bridge that no longer starts where v0.4.1 did.
func TestAStoreWithNoLockStartsAllTheSame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	if err := os.Mkdir(path+".lock", 0o700); err != nil { // opens for nobody to write, root included
		t.Fatal(err)
	}
	for _, url := range []string{"file:" + path, "file::memory:", "postgres://nobody@127.0.0.1:1/none"} {
		for range 2 {
			if _, err := holdStore(context.Background(), url, waLog.Noop); err != nil {
				t.Errorf("%s: %v", url, err)
			}
		}
	}
}

// The store's files are for the bridge's own user to read, though its umask lets everyone:
// the database and what SQLite writes beside it, made now or by a bridge from before, one
// that was killed included. Catches messages and names any user of the machine may read.
func TestTheStoresFilesAreItsOwnersAlone(t *testing.T) {
	defer syscall.Umask(syscall.Umask(0))
	path := filepath.Join(t.TempDir(), "bridge.db")
	files := []string{path, path + "-wal", path + "-shm"}
	private := func(when string) {
		t.Helper()
		for _, name := range files {
			if file, err := os.Stat(name); err != nil {
				t.Error(err)
			} else if file.Mode().Perm() != 0o600 {
				t.Errorf("%s: %s is %v", when, filepath.Base(name), file.Mode())
			}
		}
	}
	st := openStore(t, path)
	private("new")

	for _, name := range files { // as v0.4.1 left them, killed
		if err := os.Chmod(name, 0o664); err != nil {
			t.Fatal(err)
		}
	}
	again := openStore(t, path)
	private("opened again")
	again.DB.Close()
	st.DB.Close()
}

// A mode that cannot be changed is said, and the store opens as it is.
func TestAStoreWhoseModeStaysOpensAllTheSame(t *testing.T) {
	kernels := "/proc/version" // for all to read, and nobody to change
	if _, err := os.Stat(kernels); err != nil {
		t.Skip(err)
	}
	var said []string
	log := warnHook{Logger: waLog.Noop, warned: func(line string) { said = append(said, line) }}
	ownStore(kernels, log)
	if len(said) != 1 || !strings.Contains(said[0], kernels) {
		t.Errorf("said %q", said)
	}
	ownStore(filepath.Join(t.TempDir(), "none yet.db"), log)
	if len(said) != 1 {
		t.Errorf("said of a store there is none of yet: %q", said[1:])
	}
}

// The file a DSN names is the one locked, however it is written; an in-memory database is
// the process's own.
func TestSQLitePath(t *testing.T) {
	for url, want := range map[string]string{
		"file:bridge.db":                       "bridge.db",
		"file:/data/bridge.db?_pragma=x(1)":    "/data/bridge.db",
		"file:///data/bridge.db":               "/data/bridge.db",
		"sqlite:/data/bridge.db":               "/data/bridge.db",
		"sqlite3:file:/data/bridge.db":         "/data/bridge.db",
		"file::memory:":                        "",
		"file:shared?mode=memory&cache=shared": "",
	} {
		if got := sqlitePath(url); got != want {
			t.Errorf("%s: %q, want %q", url, got, want)
		}
	}
}
