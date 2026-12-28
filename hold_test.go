package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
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

// storeURL is the DSN of a store eachEngine names.
func storeURL(path string) string {
	if strings.HasPrefix(path, "postgres") {
		return path
	}
	return "file:" + path + "?_pragma=busy_timeout(1)"
}

// One process at a time holds a store: a second one waits until the first lets it go, or
// until it is told to stop. A bridge that ends with its parent may be ending still when
// the parent's next one starts. Catches two bridges that connect the same sessions.
func TestOneProcessHoldsTheStore(t *testing.T) {
	holdsOften(t)
	kept := func() { t.Error("the hold is lost") }
	eachEngine(t, func(t *testing.T, newStore func() string) {
		url := storeURL(newStore())
		release, err := holdStore(context.Background(), url, waLog.Noop, kept)
		if err != nil {
			t.Fatal(err)
		}

		ctx, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer stop()
		if _, err := holdStore(ctx, url, waLog.Noop, kept); err == nil || ctx.Err() == nil {
			t.Fatalf("a second process beside the first: %v", err)
		}

		held := make(chan func(), 1)
		go func() {
			next, err := holdStore(context.Background(), url, waLog.Noop, kept)
			if err != nil {
				t.Error(err)
			}
			held <- next
		}()
		select {
		case <-held:
			t.Fatal("a second process holds the store beside the first")
		case <-time.After(300 * time.Millisecond):
		}
		release()
		select {
		case next := <-held: // at once, the first having let it go itself
			next()
		case <-time.After(HOLD_GRACE / 2):
			t.Fatal("the second process does not hold the store once the first let it go")
		}
	})
}

// A bridge started on a store another one holds serves once that one ends, and not before.
// On SQLite, where it is most likely started at the same address, it listens on nothing
// meanwhile; on Postgres it answers 503 standby, in either contract's words. One told to
// stop as it waits ends. Catches one that ends itself because the address is taken, one that
// serves the sessions beside the first, and a deploy that waits for ever for an answer.
func TestASecondProcessWaitsForTheFirst(t *testing.T) {
	holdsOften(t)
	eachEngine(t, func(t *testing.T, newStore func() string) {
		dir := t.TempDir()
		url, onPostgres := storeURL(newStore()), strings.HasSuffix(t.Name(), "postgres")
		start := func(socket string) (stop func() error) {
			ctx, cancel := context.WithCancel(context.Background())
			ended := make(chan error, 1)
			go func() {
				ended <- serve(ctx, cancel, &Config{DatabaseURL: url, BridgeToken: "t", ListenAddr: "unix:" + socket}, waLog.Noop)
			}()
			return func() error {
				cancel()
				return <-ended
			}
		}
		// what the bridge at socket answers, 0 for one that does not listen
		answers := func(socket, contract string) (int, string) {
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer).DialContext(ctx, "unix", socket)
			}}}
			req, _ := http.NewRequest(http.MethodGet, "http://bridge/sessions/5491100000000", nil)
			req.Header.Set("Authorization", "Bearer t")
			req.Header.Set(contractHeader, contract)
			resp, err := client.Do(req)
			if err != nil {
				return 0, ""
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, string(body)
		}
		until := func(what, socket string, want int) {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				if got, body := answers(socket, "2"); got == want {
					return
				} else if time.Now().After(deadline) {
					t.Fatalf("%s: %d %s", what, got, body)
				}
			}
		}

		one, two := filepath.Join(dir, "1.sock"), filepath.Join(dir, "2.sock")
		if !onPostgres {
			two = one
		}
		first := start(one)
		until("the first does not serve", one, http.StatusNotFound)
		waits := start(two)
		if onPostgres {
			until("a second beside the first", two, http.StatusServiceUnavailable)
			if _, body := answers(two, "2"); !strings.Contains(body, `"code":"standby"`) {
				t.Errorf("in standby it says %s", body)
			}
			if status, body := answers(two, "1"); status != http.StatusServiceUnavailable || strings.Contains(body, "{") {
				t.Errorf("in standby contract 1 hears %d %s", status, body)
			}
		} else {
			time.Sleep(100 * time.Millisecond)
		}
		if err := waits(); err != nil {
			t.Errorf("told to stop as it waits: %v", err)
		}
		if status, _ := answers(one, "2"); status != http.StatusNotFound {
			t.Errorf("the first answers %d once a second gave up", status)
		}

		second := start(two)
		if err := first(); err != nil {
			t.Error(err)
		}
		until("the second does not serve once the first ended", two, http.StatusNotFound)
		if err := second(); err != nil {
			t.Error(err)
		}
	})
}

// What cannot be locked is started without: another user's lock file, or a store that is
// no file. Catches a bridge that no longer starts where v0.4.1 did.
func TestAStoreWithNoLockStartsAllTheSame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	if err := os.Mkdir(path+".lock", 0o700); err != nil { // opens for nobody to write, root included
		t.Fatal(err)
	}
	for _, url := range []string{"file:" + path, "file::memory:"} {
		for range 2 {
			if _, err := holdStore(context.Background(), url, waLog.Noop, nil); err != nil {
				t.Errorf("%s: %v", url, err)
			}
		}
	}
}

// A process that stood still for as long as the next holder waits, by its own clock or by
// the wall's, knows as it wakes that it holds nothing, and does not ask first. One asked in
// time goes on until it is told no. Catches a process thawed beside the one that took its
// place, on the same sessions for as long as an answer takes.
func TestAHolderThatStoodStillHoldsNothing(t *testing.T) {
	const every = time.Millisecond
	begun := time.Now()
	for name, stood := range map[string]func(time.Duration) time.Time{
		"frozen": begun.Add,
		"paused": func(away time.Duration) time.Time { return begun.Round(0).Add(away) }, // whose own clock stood still too
	} {
		asked, seconds := 0, 0
		clock := func() time.Time {
			if seconds++; asked == 3 {
				seconds += 9
			}
			return stood(time.Duration(seconds) * time.Second)
		}
		err := watchHold(nil, every, 9*time.Second, clock, func() error {
			if asked++; asked > 10 {
				return errors.New("it goes on asking")
			}
			return nil
		})
		if err == nil || asked != 3 {
			t.Errorf("%s: it asks %d times, and says %v", name, asked, err)
		}
	}
	if err := watchHold(nil, every, 9*time.Second, time.Now, func() error { return errors.New("no") }); err == nil {
		t.Error("told no, it holds the store still")
	}
	done := make(chan struct{})
	close(done)
	if err := watchHold(done, time.Hour, 9*time.Second, time.Now, nil); err != nil {
		t.Error(err)
	}
}

// Postgres drops the connection a hold is on, as in a failover, and hands the lock to
// whoever waits: the new holder opens nothing until the old one has stopped. Catches two
// processes on every session for the time the first takes to notice.
func TestAHoldThatIsLostIsNotTakenWhileItsHolderStillRuns(t *testing.T) {
	server := os.Getenv(testPostgresEnv)
	if server == "" {
		t.Skip(testPostgresEnv + " is unset")
	}
	if HOLD_CHECK+HOLD_ANSWER >= HOLD_GRACE {
		t.Errorf("a new holder waits %s, and the old one may take %s to notice", HOLD_GRACE, HOLD_CHECK+HOLD_ANSWER)
	}
	holdsOften(t)
	check, answer, grace := HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE
	t.Cleanup(func() { HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE = check, answer, grace })
	HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE = 100*time.Millisecond, 500*time.Millisecond, 3*time.Second

	url := freshDatabase(t, server)
	lost := make(chan time.Time, 1)
	first, err := holdStore(context.Background(), url, waLog.Noop, func() { lost <- time.Now() })
	if err != nil {
		t.Fatal(err)
	}
	took := make(chan time.Time, 1)
	go func() {
		second, err := holdStore(context.Background(), url, waLog.Noop, func() { t.Error("the second's hold is lost") })
		if err != nil {
			t.Error(err)
			return
		}
		took <- time.Now()
		second()
	}()

	admin, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec(`
		select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory' and granted
		and database = (select oid from pg_database where datname = current_database())`); err != nil {
		t.Fatal(err)
	}
	knew := <-lost
	if by := <-took; !by.After(knew) {
		t.Errorf("a second process holds the store %s before the first knows it does not", knew.Sub(by))
	}
	first()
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
