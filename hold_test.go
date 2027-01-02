package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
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
// the wall's, knows as it wakes that it holds nothing, and does not ask first; nor does it
// believe the yes it was waiting for. One asked in time goes on until it is told no. Catches
// a process thawed beside the one that took its place, on the same sessions for as long as
// an answer takes.
func TestAHolderThatStoodStillHoldsNothing(t *testing.T) {
	const every, most = time.Millisecond, 9 * time.Second
	begun := time.Now()
	for name, stood := range map[string]func(time.Duration) time.Time{
		"frozen": begun.Add,
		"paused": func(away time.Duration) time.Time { return begun.Round(0).Add(away) }, // whose own clock stood still too
	} {
		// The clock is read once at first, and as each answer is asked for and comes.
		for when, reading := range map[string]int{"as it waits for the third answer": 7, "before the fourth is asked for": 8} {
			asked, read, seconds := 0, 0, 0
			clock := func() time.Time {
				seconds++
				if read++; read == reading {
					seconds += 9
				}
				return stood(time.Duration(seconds) * time.Second)
			}
			err := watchHold(nil, every, most, clock, func(time.Time) error {
				if asked++; asked > 10 {
					return errors.New("it goes on asking")
				}
				return nil
			})
			if err == nil || asked != 3 || read != reading {
				t.Errorf("%s %s: it asks %d times, reads the clock %d, and says %v", name, when, asked, read, err)
			}
		}
	}
	// Slow answers leave the next one no more time than the store is its own.
	var asks []time.Time
	if err := watchHold(nil, every, most, time.Now, func(by time.Time) error {
		if n := len(asks); n > 0 && by.After(asks[n-1].Add(most)) {
			t.Errorf("answer %d may come %s after the last was asked for", n+1, by.Sub(asks[n-1]))
		}
		if asks = append(asks, time.Now()); len(asks) == 4 {
			return errors.New("no")
		}
		time.Sleep(20 * time.Millisecond)
		return nil
	}); err == nil || len(asks) != 4 {
		t.Error("told no, it holds the store still")
	}
	done := make(chan struct{})
	close(done)
	if err := watchHold(done, time.Hour, most, time.Now, nil); err != nil {
		t.Error(err)
	}
}

// lineTo is the Postgres at dsn through a line that can be cut, after which it carries
// nothing, and neither end hears of it.
func lineTo(t *testing.T, dsn string) (through string, cut func()) {
	t.Helper()
	var isCut atomic.Bool
	carry := func(to, from net.Conn) {
		piece := make([]byte, 32<<10)
		for {
			n, err := from.Read(piece)
			if isCut.Load() {
				return
			}
			if err != nil {
				to.Close()
				return
			}
			_, _ = to.Write(piece[:n])
		}
	}
	return between(t, dsn, func(near, far net.Conn) {
		go carry(near, far)
		go carry(far, near)
	}), func() { isCut.Store(true) }
}

// between is dsn through this process, which joins each connection made to it, near, with
// one of its own to the database, far. They are closed when the test ends.
func between(t *testing.T, dsn string, join func(near, far net.Conn)) (through string) {
	t.Helper()
	to, err := pgconn.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	network, address := pgconn.NetworkAddress(to.Host, to.Port)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	over, end := context.WithCancel(context.Background())
	t.Cleanup(func() { listener.Close(); end() })
	go func() {
		for {
			near, err := listener.Accept()
			if err != nil {
				return
			}
			far, err := net.Dial(network, address)
			if err != nil {
				near.Close()
				continue
			}
			context.AfterFunc(over, func() { near.Close(); far.Close() })
			join(near, far)
		}
	}()
	link := url.URL{Scheme: "postgres", User: url.UserPassword(to.User, to.Password), Host: listener.Addr().String(), Path: "/" + to.Database}
	link.RawQuery = "sslmode=disable"
	return link.String()
}

// The line between the process that holds the store and Postgres is cut, and neither hears
// of it. The holder stops, or ends if it was asked to, and only then has another the store,
// once Postgres has heard nothing for HOLD_IDLE, and opens it, whatever the first was
// writing. One that waited on that line ends too. Catches sessions nobody serves until the
// server's TCP gives up, two hours later, and a process that never ends.
func TestAHolderCutOffIsReplaced(t *testing.T) {
	server := os.Getenv(testPostgresEnv)
	if server == "" {
		t.Skip(testPostgresEnv + " is unset")
	}
	if HOLD_IDLE <= HOLD_GRACE || HOLD_IDLE <= HOLD_RETRY {
		t.Errorf("Postgres ends the session of a process silent for %s, and one that waits is for %s", HOLD_IDLE, max(HOLD_GRACE, HOLD_RETRY))
	}
	holdsOften(t)
	check, answer, grace, idle := HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE, HOLD_IDLE
	t.Cleanup(func() { HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE, HOLD_IDLE = check, answer, grace, idle })
	HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE, HOLD_IDLE = 100*time.Millisecond, 500*time.Millisecond, time.Second, 2*time.Second
	for _, asked := range []bool{false, true} {
		url := freshDatabase(t, server)
		through, cut := lineTo(t, url)
		lost := make(chan struct{})
		first, err := holdStore(context.Background(), through, waLog.Noop, func() { close(lost) })
		if err != nil {
			t.Fatal(err)
		}
		held := make(chan func(), 1)
		go func() {
			second, err := holdStore(context.Background(), url, waLog.Noop, func() { t.Error("the second's hold is lost") })
			if err != nil {
				t.Error(err)
				second = func() {}
			}
			held <- second
		}()
		waited := make(chan error, 1)
		go func() {
			_, err := holdStore(context.Background(), through, waLog.Noop, func() {})
			waited <- err
		}()
		time.Sleep(200 * time.Millisecond)
		batch, err := openStore(t, through).DB.Begin() // it is writing one as the line is cut
		if err != nil {
			t.Fatal(err)
		}
		if _, err := batch.Exec(`insert into bridge_stream (address, kind, payload, queued_at) values ('s', 'word', '{}', 1)`); err != nil {
			t.Fatal(err)
		}
		cut()
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			if !asked {
				<-lost
			}
			first()
		}()
		select {
		case <-ended:
		case second := <-held:
			second()
			t.Fatal("a second process holds the store before the first has stopped")
		case <-time.After(10 * time.Second):
			t.Fatalf("the first goes on (asked to stop: %t)", asked)
		}
		select {
		case err := <-waited:
			if err == nil {
				t.Error("one that waited on the line that was cut holds the store")
			}
		case <-time.After(10 * time.Second):
			t.Error("one that waited on the line that was cut waits for ever")
		}
		select {
		case second := <-held:
			within, enough := context.WithTimeout(context.Background(), 10*time.Second)
			if store, err := OpenStore(within, url, waLog.Noop); err != nil {
				t.Errorf("the second holds the store and does not open it: %v", err)
			} else {
				store.DB.Close()
			}
			enough()
			second()
		case <-time.After(10 * time.Second):
			t.Fatal("nobody holds the store")
		}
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

// lender is a small Postgres pooler, before a server's sessions it opened itself. In session
// mode each client keeps the one it was lent; in transaction mode it lends one for each
// statement, or each transaction, the last it got back unless it goes by turns.
type lender struct {
	bySession, byTurns atomic.Bool

	mu   sync.Mutex
	idle []*pgconn.PgConn
}

// newLender is a pooler of as many sessions of the server at url, and the URL through it.
func newLender(t *testing.T, url string, sessions int) (*lender, string) {
	t.Helper()
	p := &lender{}
	database, err := pgconn.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	database.RuntimeParams["search_path"] = schemaName
	for range sessions {
		session, err := pgconn.ConnectConfig(context.Background(), database)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { session.Close(context.Background()) })
		p.idle = append(p.idle, session)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go p.serve(client)
		}
	}()
	return p, fmt.Sprintf("postgres://%s@%s/%s?sslmode=disable", database.User, listener.Addr(), database.Database)
}

func (p *lender) lend() *pgconn.PgConn {
	for ; ; time.Sleep(time.Millisecond) {
		p.mu.Lock()
		if n := len(p.idle); n > 0 {
			at := n - 1
			if p.byTurns.Load() {
				at = 0
			}
			session := p.idle[at]
			p.idle = slices.Delete(p.idle, at, at+1)
			p.mu.Unlock()
			return session
		}
		p.mu.Unlock()
	}
}

func (p *lender) takeBack(session *pgconn.PgConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.idle = append(p.idle, session)
}

func (p *lender) serve(client net.Conn) {
	defer client.Close()
	ours := pgproto3.NewBackend(client, client)
	if _, err := ours.ReceiveStartupMessage(); err != nil {
		return
	}
	for _, hello := range []pgproto3.BackendMessage{
		&pgproto3.AuthenticationOk{},
		&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"},
		&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"},
		&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
	} {
		ours.Send(hello)
	}
	if ours.Flush() != nil {
		return
	}
	var session *pgconn.PgConn
	defer func() {
		if session != nil {
			p.takeBack(session)
		}
	}()
	for {
		asked, err := ours.Receive()
		query, ok := asked.(*pgproto3.Query)
		if err != nil || !ok { // what the bridge says is all in the simple protocol
			return
		}
		if session == nil {
			session = p.lend()
		}
		session.Frontend().Send(query)
		if session.Frontend().Flush() != nil {
			return
		}
		for ready := false; !ready; {
			said, err := session.Frontend().Receive()
			if err != nil {
				return
			}
			ours.Send(said)
			if end, ok := said.(*pgproto3.ReadyForQuery); ok {
				ready = true
				if end.TxStatus == 'I' && !p.bySession.Load() {
					p.takeBack(session)
					session = nil
				}
			}
		}
		if ours.Flush() != nil {
			return
		}
	}
}

// A lock taken through a pooler in transaction mode is the pooler's. The bridge says so and
// does not start: however the pooler lends its sessions, whether or not another process holds
// the store, and leaving no lock there. In session mode it holds the store as with no pooler,
// and the session goes back as it was lent. Catches a bridge that runs there beside another,
// one that waits for ever, in standby, for a lock its own last run left with the pooler, and
// somebody else's session ended after it.
func TestAPoolerInTransactionModeIsRefused(t *testing.T) {
	server := os.Getenv(testPostgresEnv)
	if server == "" {
		t.Skip(testPostgresEnv + " is unset")
	}
	holdsOften(t)
	url := freshDatabase(t, server)
	kept := func() { t.Error("the hold is lost") }
	admin, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	refused := func(when string) {
		t.Helper()
		for _, sessions := range []int{1, 2, 3, 7} {
			for _, byTurns := range []bool{false, true} {
				p, through := newLender(t, url, sessions)
				p.byTurns.Store(byTurns)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, err := holdStore(ctx, through, waLog.Noop, func() {})
				cancel()
				if !errors.Is(err, errPooled) {
					t.Fatalf("%s, a pooler of %d, by turns %v: %v", when, sessions, byTurns, err)
				}
			}
		}
	}

	refused("nobody holding it")
	locks := -1
	if err := admin.QueryRow(`select count(*) from pg_locks where locktype = 'advisory'
		and database = (select oid from pg_database where datname = current_database())`).Scan(&locks); err != nil || locks != 0 {
		t.Errorf("refused, it leaves %d locks with the pooler: %v", locks, err)
	}

	p, through := newLender(t, url, 3)
	p.bySession.Store(true)
	release, err := holdStore(context.Background(), through, waLog.Noop, kept)
	if err != nil {
		t.Fatalf("in session mode: %v", err)
	}
	refused("another process holding it")
	release()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		p.mu.Lock()
		back := len(p.idle)
		p.mu.Unlock()
		if back == 3 {
			break
		}
	}
	for range 3 {
		session := p.lend()
		said, err := session.Exec(context.Background(), `select current_setting('idle_session_timeout'), count(*) from pg_locks
			where locktype = 'advisory' and pid = pg_backend_pid()`).ReadAll()
		if err != nil || string(said[0].Rows[0][0]) != "0" || string(said[0].Rows[0][1]) != "0" {
			t.Errorf("the pooler has a session back with %q: %v", said[0].Rows, err)
		}
	}
}

// The connection the store is held on is asked whose session it is, and not only whether it
// answers: one the server's side of was changed for another holds nothing. Catches a bridge
// that goes on without its lock behind a pooler, which answers for a session that is gone.
func TestAHoldBehindAnotherSessionIsLost(t *testing.T) {
	server := os.Getenv(testPostgresEnv)
	if server == "" {
		t.Skip(testPostgresEnv + " is unset")
	}
	check := HOLD_CHECK
	t.Cleanup(func() { HOLD_CHECK = check })
	HOLD_CHECK = 20 * time.Millisecond

	p, through := newLender(t, freshDatabase(t, server), 3)
	p.bySession.Store(true)
	p.byTurns.Store(true)
	lost := make(chan struct{})
	release, err := holdStore(context.Background(), through, waLog.Noop, func() { close(lost) })
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost:
		t.Fatal("in session mode the hold is lost")
	case <-time.After(10 * HOLD_CHECK):
	}
	p.bySession.Store(false)
	select {
	case <-lost:
	case <-time.After(10 * time.Second):
		t.Error("another session answers its connection, and it goes on")
	}
	release()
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
