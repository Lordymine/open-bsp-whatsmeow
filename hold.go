package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// A store is one process's. Two bridges on one would each connect every session, and
// WhatsApp would have them take each other's place. And a SQLite store is its own user's:
// what is in it is people's names and messages, whether or not its keys are sealed.

// HOLD_RETRY is how often a process in standby tries the hold again.
var HOLD_RETRY = 2 * time.Second

// holdStore has this process hold the store databaseURL names, before anything of it is
// opened, until release. While another process holds it, one that is still stopping, it
// waits, saying so, until ctx ends. lost is called if the hold goes while the process runs:
// another may hold the store then, and nothing of this one may touch a session again.
func holdStore(ctx context.Context, databaseURL string, log waLog.Logger, lost func()) (release func(), err error) {
	if isSQLite(databaseURL) {
		return holdFile(ctx, sqlitePath(databaseURL), log)
	}
	return holdAdvisory(ctx, databaseURL, log, lost)
}

// waitForHold tries take until it holds, or ctx ends. It says once that the process is in
// standby, and again each minute it stays there.
func waitForHold(ctx context.Context, log waLog.Logger, take func() (bool, error)) error {
	var since, said time.Time
	for {
		held, err := take()
		if err != nil {
			return err
		}
		if held {
			if !since.IsZero() {
				log.Infof("Holding the store, after %s", time.Since(since).Round(time.Second))
			}
			return nil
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
			return ctx.Err()
		case <-time.After(HOLD_RETRY):
		}
	}
}

// holdFile holds the SQLite store at path: an exclusive lock on a file beside it,
// `<path>.lock`, which the kernel lets go when the process ends, however it ends. The lock
// file is never removed, since a process that waits may have it open. A disk that has no
// locks does not keep the bridge from starting.
func holdFile(ctx context.Context, path string, log waLog.Logger) (release func(), err error) {
	release = func() {}
	if path == "" {
		return release, nil
	}
	file, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		log.Warnf("Lock the store failed, starting without: %v", err)
		return release, nil
	}
	err = waitForHold(ctx, log, func() (bool, error) {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		for errors.Is(err, syscall.EINTR) {
			err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		}
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		if err != nil {
			log.Warnf("Lock the store failed, starting without: %v", err)
		}
		return true, nil
	})
	if err != nil {
		file.Close()
		return release, err
	}
	return func() { file.Close() }, nil
}

// Postgres lets a lock go the moment the connection holding it dies, which its holder
// only learns by asking. So each asks every HOLD_CHECK, takes no answer within
// HOLD_ANSWER for a no, and stops at once; and whoever takes a store that was not
// let go on purpose waits HOLD_GRACE before it dials anybody, for the last holder to have
// stopped: however slow the answers, a holder with no yes to what it asked in HOLD_GRACE
// less HOLD_CHECK holds nothing (watchHold). One that stood still itself stops as it wakes.
//
// Postgres does not hear of a connection that is cut without a word, and would keep its lock
// for as long as TCP keeps the connection: two hours, where nobody set less. So it is asked
// to end the hold's session after HOLD_IDLE with nothing said, and no process that has one
// is silent for as long.
var (
	HOLD_CHECK  = time.Second
	HOLD_ANSWER = 5 * time.Second
	HOLD_GRACE  = 10 * time.Second
	HOLD_IDLE   = 30 * time.Second
)

// holdAdvisory holds the Postgres store: a session-level advisory lock, keyed by
// the bridge's name and the search_path it runs on, on a connection kept for the
// process's life. Postgres lets the lock go when that connection ends, so the
// connection is checked, and lost is called the moment it fails. bridge_hold says
// whether the last holder let go itself, its clients closed.
func holdAdvisory(ctx context.Context, databaseURL string, log waLog.Logger, lost func()) (release func(), err error) {
	every, answer, grace := HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE
	db, err := postgresPool(databaseURL)
	if err != nil {
		return nil, err
	}
	db.SetMaxIdleConns(0) // the hold's connection, and no other once it is checked
	hold, err := openHolding(ctx, db)
	if err != nil {
		db.Close()
		return nil, err
	}
	if err := refusePooled(ctx, db, hold); err != nil {
		hold.conn.Close()
		db.Close()
		return nil, err
	}
	// The session may be a pooler's, which lends it to somebody else next: it is left with
	// neither the lock nor the timeout.
	letGo := func(first ...string) {
		for _, statement := range append(first, `discard all`) {
			_ = hold.exec(context.Background(), statement) // once one has no answer, the rest fail at once
		}
		hold.conn.Close()
		db.Close()
	}
	if err := hold.exec(ctx, fmt.Sprintf(`set idle_session_timeout = %d`, HOLD_IDLE.Milliseconds())); err != nil {
		log.Warnf("A holder whose connection is cut may keep the store from everybody for hours: Postgres ends a silent session since version 14 (%v)", err)
	}
	hold.answer = answer
	var holder int // the server's session the lock is of
	err = waitForHold(ctx, log, func() (held bool, err error) {
		err = hold.ask(ctx, `
			select pg_try_advisory_lock(hashtext('open-bsp-whatsmeow'), hashtext(current_setting('search_path'))),
				pg_backend_pid()`, &held, &holder)
		return held, err
	})
	if err == nil {
		err = markHeld(ctx, hold, log, grace)
	}
	if err != nil {
		letGo()
		return nil, err
	}

	done, checking := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(checking)
		if err := watchHold(done, every, grace-every, time.Now, func(by time.Time) error {
			inTime, cancel := context.WithDeadline(context.Background(), by)
			defer cancel()
			session, err := hold.session(inTime)
			if err == nil && session != holder {
				err = errors.New("another session of the server's answers its connection")
			}
			return err
		}); err != nil {
			log.Errorf("The hold on the store is gone: %v", err)
			lost()
		}
	}()
	return func() {
		close(done)
		<-checking
		letGo(`update bridge_hold set released = true`)
	}, nil
}

// holding is a connection of the hold's: the one the store is held on, or waited for, and the
// one opened beside it to tell a pooler. Everything asked on it has answer to be answered in:
// an answer may be lost for good, and a process that has the hold to itself, or waits for it,
// ends rather than wait, to be started again.
//
// It is HOLD_ANSWER from the lock on. Nothing is held before the lock is asked for, so until
// then it is as long as a connection has to open (STORE_CONNECT): a pooler takes one in at
// once, and may have a session of the server's for it only later.
type holding struct {
	conn   *sql.Conn
	answer time.Duration
}

func openHolding(ctx context.Context, db *sql.DB) (holding, error) {
	conn, err := db.Conn(ctx)
	return holding{conn: conn, answer: STORE_CONNECT}, err
}

func (h holding) exec(ctx context.Context, statement string) error {
	ctx, enough := context.WithTimeout(ctx, h.answer)
	defer enough()
	_, err := h.conn.ExecContext(ctx, statement)
	return err
}

func (h holding) ask(ctx context.Context, query string, into ...any) error {
	ctx, enough := context.WithTimeout(ctx, h.answer)
	defer enough()
	return h.conn.QueryRowContext(ctx, query).Scan(into...)
}

// session is the server's session that answers the connection, by its process id. It is
// asked with no prepared statement, whatever the DSN says: behind a pooler in transaction
// mode one may fail as such.
func (h holding) session(ctx context.Context) (pid int, err error) {
	ctx, enough := context.WithTimeout(ctx, h.answer)
	defer enough()
	err = h.conn.QueryRowContext(ctx, `select pg_backend_pid()`, pgx.QueryExecModeSimpleProtocol).Scan(&pid)
	return pid, err
}

// errPooled is why a store behind a pooler in transaction mode is refused.
var errPooled = errors.New("DATABASE_URL goes through a pooler in transaction mode, where no lock on the store holds, " +
	"so a second bridge could run beside this one: connect to Postgres directly, or through a pooler in session mode")

// refusePooled answers errPooled when hold, on one of db's connections, is not one session of
// the server's for as long as it is open. A pooler in transaction mode lends a session for
// each statement: a lock taken there stays with the pooler, held by nobody who runs, or by
// whoever asks next. So it is found out before any lock is asked for. A session of hold's
// own answers it each time, and never another connection open beside it. A pooler that
// lends the last session it got back lends hold's to the other; one that lends the oldest
// lends hold another the second time, or its only one to both. It is asked over again for
// a pool that others use meanwhile.
func refusePooled(ctx context.Context, db *sql.DB, hold holding) error {
	other, err := openHolding(ctx, db)
	if err != nil {
		return err
	}
	defer other.conn.Close()
	own := 0
	for range 5 {
		for _, asked := range []holding{hold, hold, other} {
			session, err := asked.session(ctx)
			if err != nil {
				return err
			}
			if own == 0 {
				own = session
			}
			if (session == own) != (asked == hold) {
				return errPooled
			}
		}
	}
	return nil
}

// markHeld writes in the store that this process holds it, once the last one that did has
// stopped: at once when it let the store go itself, and after grace when it did not.
func markHeld(ctx context.Context, hold holding, log waLog.Logger, grace time.Duration) error {
	for _, statement := range []string{
		"create schema if not exists " + schemaName,
		"create table if not exists bridge_hold (one integer primary key, released boolean not null)",
	} {
		if err := hold.exec(ctx, statement); err != nil {
			return err
		}
	}
	released := true
	err := hold.ask(ctx, `select released from bridge_hold`, &released)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if !released {
		log.Warnf("The store's last holder did not let it go: giving it %s to notice", grace)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(grace):
		}
		// It has stopped. Where its connections were cut without a word, a transaction it was
		// in the middle of is open still, and OpenStore would wait for it as long as TCP.
		if err := hold.exec(ctx, `
			select pg_terminate_backend(pid) from pg_stat_activity
			where state = 'idle in transaction' and usename = current_user and datname = current_database() and pid in (
				select pg_locks.pid from pg_locks join pg_class on pg_class.oid = relation
				join pg_namespace on pg_namespace.oid = relnamespace where nspname = current_schema())`); err != nil {
			log.Warnf("A transaction the last holder left open may keep the store waiting: %v", err)
		}
	}
	// which asks once more whether the hold is still there
	return hold.exec(ctx, `
		insert into bridge_hold (one, released) values (1, false) on conflict (one) do update set released = false`)
}

// watchHold asks every so often whether the store is held still, and returns why it is not,
// or nil once done. A process may be stopped as a whole, for longer than whoever takes the
// store after it waits: its machine paused, its container frozen. It has asked nothing
// meanwhile, and wakes with every client it had. So one that wakes most or later after the
// last time it asked and was told yes holds nothing, and does not ask: each second it did
// would be one of two clients on one session. Nor does an answer that comes as late count,
// and ask is told by when it is to have one.
func watchHold(done <-chan struct{}, every, most time.Duration, now func() time.Time, ask func(by time.Time) error) error {
	last := now()
	stoodStill := func(at time.Time) error {
		// By either clock: a paused machine's own may have stood still with it.
		if away := max(at.Sub(last), at.Round(0).Sub(last.Round(0))); away >= most {
			return fmt.Errorf("the process stood still for %s", away)
		}
		return nil
	}
	for {
		select {
		case <-done:
			return nil
		case <-time.After(every):
		}
		asked := now()
		if err := stoodStill(asked); err != nil {
			return err
		}
		if err := ask(last.Add(most)); err != nil {
			return err
		}
		if err := stoodStill(now()); err != nil {
			return err
		}
		last = asked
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
