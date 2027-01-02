package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"time"
	"unicode"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
)

// Media are fetched lazily (API.md, Media): an item's file part names a row of
// bridge_stream_media, which keeps where WhatsApp holds the file and what opens it, and
// the bridge downloads it when the consumer asks, keeping nothing. WhatsApp signs a file's
// path for usually some 30 days from the message that brings it, and the longest window is
// of 7 (DEFAULT_WINDOW_MAX_HOURS). Contract 1's push takes the bytes as the message comes
// (carryMedium).
//
// A file is handled whole: its bytes are read, decrypted or encrypted, and handed
// to whoever asked, contract 1's receiver or WhatsApp. WhatsApp seals a file whole, so
// what it is, and that it is the one sent, is known at its last byte. What a file weighs
// is its sender's word, and anybody who knows the number sends one. So a file is refused
// by the size it declares before a byte of it is read, no more than its limit is read
// whatever it declared, the files handled at once have to fit in memory (room.go), and
// one that fails, or stops the process, does not do so without end (MEDIUM_TRIES,
// MEDIA_TRIES).

const (
	// MEDIA_MAX is the largest file the bridge reads for contract 1's receiver,
	// which has a cap of its own: the most a send may carry too. A stream's medium
	// is served up to STREAM_MEDIA_MAX.
	MEDIA_MAX = 100 << 20

	// PICTURE_MAX is the largest profile picture the bridge reads.
	PICTURE_MAX = 10 << 20

	// HISTORY_INFLATES is how many times larger than its download a history sync
	// is taken to be until it is known.
	HISTORY_INFLATES = 8

	// MEDIUM_TRIES is how many tries at a stream's medium may fail, or be cut by the
	// process's stop, before it is gone for whoever asks: what waits behind it in the
	// stream has waited long enough. As many as contract 1's file gets that stalls.
	MEDIUM_TRIES = 5

	// MEDIA_TRIES is how many times the process may stop while it handles one file of
	// contract 1's push: past it the message arrives without the file.
	MEDIA_TRIES = 3
)

var (
	// MEDIUM_ANSWER is how long whoever asks for a medium waits for its first byte, or a
	// refusal: less than the 100 seconds a proxy in between may give the bridge.
	MEDIUM_ANSWER = 90 * time.Second

	// MEDIUM_KEPT is how long a medium that came is held for whoever asked for it and was
	// told to ask again. A post is made again a minute later at most (DELIVERY_BACKOFF).
	MEDIUM_KEPT = 2 * time.Minute
)

// mediumSource is where a medium's bytes are: the path WhatsApp's media servers have the
// file under, sealed, and what opens it and tells that it is the one that was sent. It is
// the part of the message that whatsmeow downloads by.
type mediumSource struct {
	// What WhatsApp's encryption calls the file's kind (whatsmeow.MediaType), or
	// sourceProfile.
	Kind string `json:"kind"`
	Path string `json:"path,omitempty"`
	Key  []byte `json:"key,omitempty"`
	// The file's hash, and the one it has sealed.
	SHA256    []byte `json:"sha256,omitempty"`
	EncSHA256 []byte `json:"enc_sha256,omitempty"`
	// The person a profile picture is of, which is all it takes to ask for its link.
	Peer string `json:"peer,omitempty"`
}

// sourceProfile is the kind of a person's picture.
const sourceProfile = "profile"

// sourceOf is where the file a message carries is.
func sourceOf(file whatsmeow.DownloadableMessage) mediumSource {
	return mediumSource{
		Kind: string(whatsmeow.GetMediaType(file)), Path: file.GetDirectPath(), Key: file.GetMediaKey(),
		SHA256: file.GetFileSHA256(), EncSHA256: file.GetFileEncSHA256(),
	}
}

func (s mediumSource) GetDirectPath() string             { return s.Path }
func (s mediumSource) GetMediaKey() []byte               { return s.Key }
func (s mediumSource) GetFileSHA256() []byte             { return s.SHA256 }
func (s mediumSource) GetFileEncSHA256() []byte          { return s.EncSHA256 }
func (s mediumSource) GetMediaType() whatsmeow.MediaType { return whatsmeow.MediaType(s.Kind) }

// errGone is a medium nobody will have again: WhatsApp no longer serves it, what it serves
// is not the file that was sent, or the tries at it are spent.
var errGone = errors.New("this medium is gone")

// errComing is a medium that is still on its way to whoever asked for it.
var errComing = errors.New("still on its way, ask again")

// tooLarge is a medium over what the consumer takes, by what is known of its size.
type tooLarge int64

func (e tooLarge) Error() string { return fmt.Sprintf("the medium is %d bytes or more", int64(e)) }

// HISTORY_MAX is the largest history sync the bridge imports, inflated
// (HISTORY_MAX_MB); one is downloaded up to half of it. Read into its messages a sync
// takes many times its size, some 45 when they are a few words long (README, History
// and memory).
var HISTORY_MAX int64 = DEFAULT_HISTORY_MAX_MB << 20

// importUpTo sets the largest history sync imported, which what the ones imported at
// once add up to is never over.
func importUpTo(mb int) {
	HISTORY_MAX = int64(mb) << 20
	historyLane = newLane(min(HISTORY_MEMORY, HISTORY_MAX))
}

// A file's type and name are its sender's words too, and an HTTP client may refuse a
// whole answer for one header it cannot read. So a header carries them only as headerType
// and headerName have them; the message itself says both as they were written.

// HEADER_WORDS_MAX is the longest type or name a header carries, in bytes.
const HEADER_WORDS_MAX = 255

// headerType is a file's type for a header: the sender's where it is a media type in
// printable ASCII and no longer than HEADER_WORDS_MAX, else that of bytes nobody knows.
func headerType(mimeType string) string {
	unprintable := func(r rune) bool { return r < ' ' || r > '~' }
	if len(mimeType) <= HEADER_WORDS_MAX && !strings.ContainsFunc(mimeType, unprintable) {
		if kind, _, err := mime.ParseMediaType(mimeType); err == nil && strings.Contains(kind, "/") {
			return mimeType
		}
	}
	return "application/octet-stream"
}

// headerName is a file's name for a header, "" where it has none or cannot go in one: it
// has a control character, or is longer than HEADER_WORDS_MAX.
func headerName(name string) string {
	if strings.ContainsFunc(name, unicode.IsControl) || len(name) > HEADER_WORDS_MAX {
		return ""
	}
	return name
}

// errOverLimit is a file larger than what was to be read of it.
var errOverLimit = errors.New("the file is larger than what is read of it")

// MEDIA_SEAL is what WhatsApp's encryption adds to a file at most: the padding of
// its last block and the MAC after it.
const MEDIA_SEAL = 16 + 10

type mediaReadKey struct{}

// mediaRead is what a download by the session's client may do: read so many bytes of a
// file, while they come.
type mediaRead struct {
	most  int64
	stall *stall
}

// mediaTransport is how a session's client reaches WhatsApp's media servers. The
// client reads an answer to its end into memory, however long it is and however long it
// takes, so the answer is cut here: reading past the limit is errOverLimit, and a
// server that sends nothing for DOWNLOAD_STALL is errStalled. A file sent ends the same
// way, when WhatsApp takes nothing of it.
type mediaTransport struct {
	inner http.RoundTripper
}

func (t mediaTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	allowed, ok := req.Context().Value(mediaReadKey{}).(mediaRead)
	if !ok {
		allowed.most = MEDIA_MAX
	}
	ctx, cancel := context.WithCancelCause(req.Context())
	bounded, watch := req.WithContext(ctx), watchStall(cancel, DOWNLOAD_STALL)
	if req.Body != nil {
		watch.stop()
		watch = watchStall(cancel, UPLOAD_STALL)
		bounded.Body = sending{req.Body, watch, UPLOAD_ANSWER}
	}
	resp, err := t.inner.RoundTrip(bounded)
	watch.stop()
	if err != nil {
		if err = ofStall(ctx, err); req.Body != nil || !errors.Is(err, errStalled) {
			return nil, err
		}
		// Said at the first read, not here, as is an answer too long: the client
		// takes an error of the transport's for the network's, and asks the same
		// server again before it asks the next one.
		return &http.Response{
			Status: "200 OK", StatusCode: http.StatusOK, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Header: http.Header{}, ContentLength: -1, Request: req, Body: failing{err},
		}, nil
	}
	left := allowed.most + MEDIA_SEAL
	if resp.ContentLength > left {
		left = -1
	}
	resp.Body = &mediaBody{ReadCloser: resp.Body, left: left, ctx: ctx,
		stalls: [2]*stall{watchStall(cancel, DOWNLOAD_STALL), allowed.stall}}
	return resp, nil
}

// mediaBody is an answer read up to a limit, while it comes.
type mediaBody struct {
	io.ReadCloser
	left   int64 // -1: nothing of it is read
	ctx    context.Context
	stalls [2]*stall // the server's and the whole download's
}

func (b *mediaBody) Read(p []byte) (int, error) {
	if b.left < 0 {
		return 0, errOverLimit
	}
	if int64(len(p)) > b.left+1 {
		p = p[:b.left+1] // one past the limit tells an answer that ends there from one that goes on
	}
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.stalls[0].moved()
		b.stalls[1].moved()
	}
	if b.left -= int64(n); b.left < 0 {
		return 0, errOverLimit
	}
	return n, ofStall(b.ctx, err)
}

func (b *mediaBody) Close() error {
	b.stalls[0].stop()
	return b.ReadCloser.Close()
}

// failing is an answer whose first read is an error.
type failing struct{ err error }

func (b failing) Read([]byte) (int, error) { return 0, b.err }
func (failing) Close() error               { return nil }

// newMediaHTTP is the HTTP client a session's client downloads and uploads with:
// its own connections, as whatsmeow gives it, behind the limits.
func newMediaHTTP() *http.Client {
	return &http.Client{Transport: mediaTransport{http.DefaultTransport.(*http.Transport).Clone()}}
}

// download is a file read from WhatsApp's media servers into memory.
type download struct {
	declared, most int64
	hold           func(ctx context.Context, size int64) (*room, error)
	read           func(ctx context.Context) ([]byte, error)
	// The wait before each try again of one that stalled. A file somebody asked for has
	// none: they ask again.
	retry []time.Duration

	// touch is called as there is room, before a byte is read, and let when the room
	// is given back for another try: a process that stops in between stopped over
	// the file, one that stops while the file waits did not.
	touch func() error
	let   func()
}

// run downloads the file and answers it with the room its bytes take, which the caller
// leaves once they are let go. It takes the room its sender declared for it. One that
// is larger after all, and there are senders who say it wrong, is read again with the
// most there is, as is one that declares nothing. One that stalls gives its room back,
// for the files that wait, and is asked for again (retry).
func (d download) run(ctx context.Context) ([]byte, *room, error) {
	size, stalls := d.declared, 0
	if size <= 0 || size > d.most {
		size = d.most
	}
	for {
		data, held, err := d.once(ctx, size)
		var wait time.Duration
		switch {
		case err == nil:
			return data, held, nil
		case errors.Is(err, errOverLimit) && size < d.most:
			size = d.most
		case errors.Is(err, errStalled) && stalls < len(d.retry):
			wait = d.retry[stalls]
			stalls++
		default:
			return nil, nil, err
		}
		d.let()
		time.Sleep(wait)
	}
}

// once is one try at the file, with the room it has: kept when the file came, and given
// back however else the try ends.
func (d download) once(ctx context.Context, size int64) ([]byte, *room, error) {
	held, err := d.hold(ctx, size)
	if err != nil {
		return nil, nil, err
	}
	came := false
	defer func() {
		if !came {
			held.leave()
		}
	}()
	if err := d.touch(); err != nil {
		return nil, nil, err
	}
	data, err := d.within(ctx, size)
	if err != nil {
		return nil, nil, err
	}
	came = true
	return data, held, nil
}

// within has the client read the file, so many bytes at most: errOverLimit when it has
// more, errStalled when nothing of it came for DOWNLOAD_PATIENCE, whatever the client
// was waiting for, and errCrawled when it is still coming after DOWNLOAD_LONGEST.
func (d download) within(ctx context.Context, size int64) ([]byte, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	watch := watchStall(cancel, DOWNLOAD_PATIENCE)
	defer watch.stop()
	longest := time.AfterFunc(DOWNLOAD_LONGEST, func() { cancel(errCrawled) })
	defer longest.Stop()
	data, err := d.read(context.WithValue(ctx, mediaReadKey{}, mediaRead{size, watch}))
	if err != nil {
		if errors.Is(context.Cause(ctx), errCrawled) {
			return nil, fmt.Errorf("%w after %s", errCrawled, DOWNLOAD_LONGEST)
		}
		return nil, ofStall(ctx, err)
	}
	if int64(len(data)) > size {
		return nil, errOverLimit
	}
	return data, nil
}

// errStore is a file, a history sync or a profile left untouched because the store failed:
// where the file is could not be kept, or the try at it counted, or the profile written. So
// the message is left for WhatsApp to deliver again, the sync for once the store answers,
// the profile for the next read, and the medium for whoever asks again.
var errStore = errors.New("the bridge's store failed")

// mediumOf names the medium of message id to the session's consumer, and answers its uri
// and its size: where it is, kept in the stream for whoever asks, or under contract 1's
// push its bytes, handed over now.
func (m *Manager) mediumOf(session *Session, id string, media *inboundMedia) (uri string, size int64, err error) {
	if openbsp, pushed := session.delivery().receiver.(*OpenBSP); pushed {
		return m.carryMedium(session, openbsp, id, media)
	}
	size = int64(min(media.size, math.MaxInt64))
	uri, err = m.stream.KeepMedium(session.key().String(), StreamMedium{
		MimeType: media.mime, Name: media.name, Size: size, Source: sourceOf(media.source),
	})
	return uri, size, err
}

// fetches are the media on their way to whoever asked for them, one download for each
// medium however many ask. A download goes on without them: one that takes longer than
// they wait (MEDIUM_ANSWER), for its room or on the line, is there when they ask again.
type fetches struct {
	mu      sync.Mutex
	of      map[string]*fetching // by the medium's id
	stopped bool                 // the bridge stops: none is started
	running sync.WaitGroup
}

// fetching is one of them. done closes once it ended, with its bytes and their room or
// with err.
type fetching struct {
	done   chan struct{}
	cancel context.CancelFunc
	data   []byte
	held   *room
	err    error
	asking int // how many wait for it, or read it
}

// ask joins the download of a medium, read when nobody asked for it yet, and waits for it
// until ctx ends. The bytes are the caller's until it calls let.
func (f *fetches) ask(ctx context.Context, id string, read func(context.Context) ([]byte, *room, error)) (data []byte, let func(), err error) {
	f.mu.Lock()
	it := f.of[id]
	if it == nil {
		if f.stopped {
			f.mu.Unlock()
			return nil, nil, errComing
		}
		on, cancel := context.WithCancel(context.Background())
		it = &fetching{done: make(chan struct{}), cancel: cancel}
		if f.of == nil {
			f.of = map[string]*fetching{}
		}
		f.of[id] = it
		f.running.Go(func() {
			defer cancel()
			data, held, err := read(on)
			f.mu.Lock()
			defer f.mu.Unlock()
			it.data, it.held, it.err = data, held, err
			close(it.done)
			if err != nil {
				delete(f.of, id) // the next to ask tries again
				return
			}
			time.AfterFunc(MEDIUM_KEPT, func() { f.drop(id, it) })
		})
	}
	it.asking++
	f.mu.Unlock()

	select {
	case <-it.done:
	case <-ctx.Done():
		f.leave(id, it, false)
		return nil, nil, errComing
	}
	if it.err != nil {
		f.leave(id, it, false)
		return nil, nil, it.err
	}
	return it.data, func() { f.leave(id, it, true) }, nil
}

// leave is one who asked for a medium going, having had it or not. It is let go with the
// last who had it, and stays for who did not.
func (f *fetches) leave(id string, it *fetching, had bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if had && f.of[id] == it && it.asking == 1 {
		delete(f.of, id)
	}
	if it.asking--; it.asking == 0 && f.of[id] != it {
		it.letGo()
	}
}

// drop lets a medium go that nobody came back for.
func (f *fetches) drop(id string, it *fetching) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.of[id] != it {
		return
	}
	delete(f.of, id)
	if it.asking == 0 {
		it.letGo()
	}
}

// letGo gives a medium's room back, and its bytes: the timer that drops it still has it.
func (it *fetching) letGo() {
	it.data = nil
	it.held.leave()
}

// stop ends every download, and returns once none is left.
func (f *fetches) stop() {
	f.mu.Lock()
	f.stopped = true
	for _, it := range f.of {
		it.cancel()
	}
	f.mu.Unlock()
	f.running.Wait()
}

// readMedium reads a medium of the session's stream for whoever asked for it, and answers
// its bytes and their room. The try is counted on the medium's row before anything of it
// is read, and stays there when the medium is what failed, or when the process stops
// meanwhile: after MEDIUM_TRIES of them it is gone, however often it is asked for and
// whatever restarts in between, and a person's picture after the first that failed. A
// failure that says nothing of the medium (saysNothing) takes the try back. One larger than
// the bridge serves is tooLarge, and one there is no having is errGone.
func (m *Manager) readMedium(ctx context.Context, session *Session, medium *StreamMedium) (data []byte, held *room, err error) {
	try := 0 // which of the medium's this is, 0 while none is counted
	touch := func() (err error) {
		if try, err = m.stream.tryMedium(medium.ID); err == nil && try > MEDIUM_TRIES {
			err = fmt.Errorf("%w: %d tries at it failed, or stopped the bridge", errGone, MEDIUM_TRIES)
		}
		return err
	}
	untouch := func() {
		if try > 0 {
			m.stream.untryMedium(medium.ID)
			try = 0
		}
	}
	defer func() {
		if r := recover(); r != nil {
			held.leave()
			data, held, err = nil, nil, errors.New("the bridge panicked over it")
			m.log.Errorf("Reading a medium panicked: %v\n%s", r, debug.Stack())
		}
		why := noFile(err)
		switch {
		case errors.Is(err, errOverLimit):
			err = tooLarge(STREAM_MEDIA_MAX + 1)
		case why != "":
			err = fmt.Errorf("%w: %s", errGone, why)
		case err != nil && !errors.Is(err, errGone) && !m.saysNothing(ctx, session, err):
			// one that crawls is as slow the next time, and a picture is waited for once
			if errors.Is(err, errCrawled) || medium.Source.Kind == sourceProfile {
				m.stream.spendMedium(medium.ID)
				try = MEDIUM_TRIES
			}
			if try == MEDIUM_TRIES {
				err = fmt.Errorf("%w: the last try at it failed: %v", errGone, withoutLink(err))
			}
			return
		}
		untouch()
	}()

	switch hold := func(ctx context.Context, size int64) (*room, error) { return readBudget.hold(ctx, size, "") }; {
	case medium.Kept:
		if held, err = hold(ctx, medium.Size); err != nil {
			return nil, nil, err
		}
		if err = touch(); err == nil {
			data, err = m.stream.keptMedium(ctx, medium.ID)
		}
		if err != nil {
			held.leave()
			return nil, nil, err
		}
	case medium.Source.Kind == sourceProfile:
		if err = touch(); err == nil {
			data, held, err = m.readProfilePicture(ctx, session, medium.Source.Peer)
		}
	default:
		data, held, err = download{
			declared: medium.Size, most: STREAM_MEDIA_MAX, hold: hold, touch: touch, let: untouch,
			read: func(ctx context.Context) ([]byte, error) { return m.wireOf(session).Download(ctx, medium.Source) },
		}.run(ctx)
	}
	held.keep(int64(len(data)))
	return data, held, err
}

// saysNothing is whether a try at a medium failed for what is not the medium: the bridge
// stops, its store fails, the session has no link or WhatsApp does not tell it where the
// media servers are, or a rate is spent, WhatsApp's or the bridge's own. All of an
// account's media fail so at once, and what bounds it is what bounds its items, the
// window: counted, an account that is offline a while would lose every file it is owed.
func (m *Manager) saysNothing(ctx context.Context, session *Session, err error) bool {
	if ctx.Err() != nil || errors.Is(err, errStore) || session != nil && !m.linked(session) || isFlood(err) {
		return true
	}
	if refused, ok := errors.AsType[whatsmeow.DownloadHTTPError](err); ok && refused.StatusCode == http.StatusTooManyRequests {
		return true
	}
	_, limited := errors.AsType[*rateLimited](err)
	return limited || strings.Contains(err.Error(), "failed to refresh media connections")
}

// What the library's errors say, that have no name, when what a message says of its file
// can be no file's: a path that is none, a hash of another length, bytes that open and do
// not end as a sealed file does.
var noFiles = []string{
	"media download path does not start with slash", "invalid checksum length", "failed to decrypt file",
}

// noFile is why a download failed for what the file is, "" when it failed on the way to it:
// the media servers refuse it, or hold another thing than the message describes, and asking
// again changes neither. The message is its sender's to write, so what they may write
// wrong is told here: a file asked for without end holds up what comes after it.
func noFile(err error) (why string) {
	if refused, ok := errors.AsType[whatsmeow.DownloadHTTPError](err); ok {
		if refused.StatusCode < http.StatusInternalServerError &&
			refused.StatusCode != http.StatusRequestTimeout && refused.StatusCode != http.StatusTooManyRequests {
			return refused.Error()
		}
		return ""
	}
	for _, wrong := range []error{
		whatsmeow.ErrInvalidMediaSHA256, whatsmeow.ErrInvalidMediaEncSHA256, whatsmeow.ErrInvalidMediaHMAC,
		whatsmeow.ErrInvalidUnencryptedMediaSHA256, whatsmeow.ErrTooShortFile,
		whatsmeow.ErrNoURLPresent, whatsmeow.ErrUnknownMediaType,
	} {
		if errors.Is(err, wrong) {
			return wrong.Error()
		}
	}
	if about, ok := errors.AsType[*url.Error](err); ok && about.Op == "parse" {
		return withoutLink(err).Error()
	}
	for _, said := range noFiles {
		if err != nil && strings.Contains(err.Error(), said) {
			return said
		}
	}
	return ""
}

// mediaTry is what the tries at message id's file are kept under, beside those at
// writing the message (bridge_intake_tries): an id holds no space.
func mediaTry(id string) string {
	return "media " + id
}

// carryMedium hands the medium of message id to contract 1's receiver, and
// answers its uri and its size. The try is counted in the store once there is room for
// the medium, before a byte is read, and forgotten once the bytes are let go, so what
// is left of it says that the process stopped in between.
func (m *Manager) carryMedium(session *Session, receiver *OpenBSP, id string, media *inboundMedia) (uri string, size int64, err error) {
	if media.size > MEDIA_MAX {
		return "", 0, fmt.Errorf("store media: a medium of %d bytes is over the %d the bridge reads", media.size, MEDIA_MAX)
	}

	key, touched := session.key().String(), false
	data, held, err := download{
		declared: int64(media.size),
		most:     MEDIA_MAX,
		retry:    DOWNLOAD_RETRY,
		hold: func(ctx context.Context, size int64) (*room, error) {
			return carryBudget.hold(ctx, size, receiver.Base())
		},
		read: func(ctx context.Context) ([]byte, error) {
			return m.wireOf(session).Download(ctx, media.source)
		},
		touch: func() error {
			tries, err := m.countTry(key, mediaTry(id))
			if err != nil {
				return fmt.Errorf("%w: %v", errStore, err)
			}
			if tries > MEDIA_TRIES {
				// kept until the message is written, which may take another delivery
				return fmt.Errorf("the bridge stopped %d times while it handled this file", tries-1)
			}
			touched = true
			return nil
		},
		let: func() {
			m.uncountTry(key, mediaTry(id))
			touched = false
		},
	}.run(context.Background())
	defer held.leave()
	switch {
	case errors.Is(err, errOverLimit):
		err = fmt.Errorf("store media: a medium declared as %d bytes is over the %d the bridge reads", media.size, MEDIA_MAX)
	case err != nil:
		err = fmt.Errorf("download media: %w", err)
	default:
		held.keep(int64(len(data))) // posted as it is, with no copy (OpenBSP.upload)
		if uri, err = receiver.UploadMedia(session, plainText(media.name), plainText(media.mime), data); err != nil {
			err = fmt.Errorf("store media: %w", err)
		}
	}
	if touched {
		m.forgetTry(key, mediaTry(id))
	}
	return uri, int64(len(data)), err
}

// fetchHistory fetches a kept history sync and reads it, once what it inflates to is
// known to fit; whatsmeow keeps the names, secrets and settings it carries. Its try is
// counted while it has room, and is not while it waits for some. held is its room,
// left once it is imported.
func (m *Manager) fetchHistory(ctx context.Context, session *Session, row *pendingHistory) (*waHistorySync.HistorySync, *room, error) {
	touch := func() error {
		if err := m.countHistoryTries(row, row.tries+1); err != nil {
			return fmt.Errorf("%w: %v", errStore, err)
		}
		return nil
	}
	let := func() { m.uncountHistory(session.key().String(), row) }

	var held *room
	blob := row.notif.GetInitialHistBootstrapInlinePayload()
	if blob == nil {
		var err error
		size, most := row.notif.GetFileLength(), HISTORY_MAX/2
		if size > uint64(most) {
			return nil, nil, fmt.Errorf("a history sync of %d bytes is over the %d the bridge reads", size, most)
		}
		if blob, held, err = (download{
			declared: int64(size),
			most:     most,
			retry:    DOWNLOAD_RETRY,
			hold: func(ctx context.Context, size int64) (*room, error) {
				return historyLane.hold(ctx, size*HISTORY_INFLATES, "")
			},
			read:  func(ctx context.Context) ([]byte, error) { return m.wireOf(session).Download(ctx, &row.notif) },
			touch: touch,
			let:   let,
		}).run(ctx); err != nil {
			return nil, nil, fmt.Errorf("failed to download: %w", err)
		}
	}
	read := false
	defer func() {
		if !read {
			held.leave()
		}
	}()

	inflated, err := inflatedSize(blob)
	if err != nil {
		return nil, nil, err
	}
	weight := min(inflated+int64(len(blob)), historyLane.size)
	if held == nil || held.weight < weight {
		if held != nil {
			held.leave()
			let()
		}
		if held, err = historyLane.hold(ctx, weight, ""); err != nil {
			return nil, nil, err
		}
		if err = touch(); err != nil {
			return nil, nil, err
		}
	}
	held.keep(weight)
	// handed the bytes, whatsmeow downloads nothing
	data, err := session.Client.DownloadHistorySync(ctx, &waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: blob}, true)
	if err != nil {
		return nil, nil, err
	}
	read = true
	return data, held, nil
}

// inflatedSize is what a history sync's blob inflates to, read without keeping it.
func inflatedSize(blob []byte) (int64, error) {
	reader, err := zlib.NewReader(bytes.NewReader(blob))
	if err != nil {
		return 0, fmt.Errorf("failed to prepare to decompress: %w", err)
	}
	size, err := io.Copy(io.Discard, io.LimitReader(reader, HISTORY_MAX+1))
	if err != nil {
		return 0, fmt.Errorf("failed to decompress: %w", err)
	}
	if size > HISTORY_MAX {
		return 0, fmt.Errorf("a history sync of %d bytes inflates to more than the %d the bridge imports", len(blob), HISTORY_MAX)
	}
	return size, nil
}

// fetchMedia reads the file a dispatch names by link, up to one byte past most, so
// that a larger one shows, and answers it with its room. The storage has wait to
// answer, and as much again to give the file over, while it sends some of it every
// DOWNLOAD_STALL: one that hangs would hold the dispatch, its key and the room for
// good. It ends with ctx, its caller's. An error comes
// with the dispatch's status, 422 for a file that stays missing and 503 for the
// rest, and never says the link, which is signed: whoever reads it could take the
// file, and the answer is kept, by the bridge and by its caller, and logged.
func fetchMedia(ctx context.Context, link string, most int64, wait time.Duration) (data []byte, held *room, status int, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	late := time.AfterFunc(wait, func() { cancel(fmt.Errorf("storage took over %s", wait)) })
	defer late.Stop()
	failed := func(doing string, err error) ([]byte, *room, int, error) {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return nil, nil, http.StatusServiceUnavailable, fmt.Errorf("%s media: %w", doing, withoutLink(err))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return failed("fetch", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return failed("fetch", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		// A file storage no longer has, or never had, stays missing.
		status := http.StatusUnprocessableEntity
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			status = http.StatusServiceUnavailable
		}
		return nil, nil, status, fmt.Errorf("fetch media: storage responded %d", resp.StatusCode)
	}

	late.Stop() // the wait for room is not the storage's
	held, err = holdAnswer(ctx, carryBudget, resp, most)
	if err != nil {
		return failed("read", err)
	}
	late.Reset(wait)
	watch := watchStall(cancel, DOWNLOAD_STALL)
	defer watch.stop()
	body := &mediaBody{ReadCloser: resp.Body, left: most + 1, ctx: ctx, stalls: [2]*stall{watch}}
	data, err = io.ReadAll(io.LimitReader(body, most+1))
	if err != nil {
		held.leave()
		return failed("read", err)
	}
	return data, held, http.StatusOK, nil
}

// holdAnswer waits for the room resp's body takes in budget, of which no more than most
// is read, by the size it says.
func holdAnswer(ctx context.Context, budget *budget, resp *http.Response, most int64) (*room, error) {
	size := resp.ContentLength
	if size < 0 || size > most {
		size = most
	}
	return budget.hold(ctx, size, "")
}

// withoutLink is err without the link it is about, which net/url and net/http quote
// in theirs, whole or the piece of it that does not parse.
func withoutLink(err error) error {
	var about *url.Error
	for errors.As(err, &about) {
		if about.Op == "parse" {
			return errors.New("not an address that parses")
		}
		err = about.Err
	}
	if strings.Contains(err.Error(), "Location header") {
		return errors.New("storage redirected to an address that does not parse")
	}
	return err
}
