package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/cbcutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// A stream's media (API.md, Media): kept as where they are, and downloaded on the GET.

// mediumFor keeps a medium in the session's stream, and has its wire download file for it.
func mediumFor(t *testing.T, m *Manager, session *Session, name, mimeType string, file []byte) (uri string) {
	t.Helper()
	m.wire = func(*Session) waWire {
		return &fakeWire{down: true, download: func(whatsmeow.DownloadableMessage) ([]byte, error) { return file, nil }}
	}
	uri, err := m.stream.KeepMedium(session.key().String(), StreamMedium{
		MimeType: mimeType, Name: name, Size: int64(len(file)),
		Source: mediumSource{Kind: string(whatsmeow.MediaDocument), Path: "/v/file"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return uri
}

// serverOf is the bridge's HTTP server over m.
func serverOf(t *testing.T, m *Manager) *httptest.Server {
	t.Helper()
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	t.Cleanup(server.Close)
	return server
}

// getMedium asks the bridge for a medium of the session's by its uri.
func getMedium(t *testing.T, server *httptest.Server, session *Session, uri string) (*http.Response, []byte) {
	t.Helper()
	return contractCall(t, server, http.MethodGet, "/sessions/"+session.key().String()+"/"+uri, "2", "")
}

// sealed is a file as WhatsApp's media servers have it, and as a message says it is: where
// it is, the key that opens it, its hash and the one it has sealed.
type sealed struct {
	path           string
	key, sum, seal []byte
	bytes          []byte
}

const signature = "oh=01_SIGNED"

func sealFile(kind whatsmeow.MediaType, path string, file []byte) sealed {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	keys := hkdfutil.SHA256(key, nil, []byte(kind), 112)
	cut := bytes.Clone(file)
	encrypted, err := cbcutil.Encrypt(keys[16:48], keys[:16], cut)
	if err != nil {
		panic(err)
	}
	return resealed(sealed{path: path + "?ccb=11-4&" + signature + "&oe=6A7B8C9D", key: key, sum: sumOf(file)}, kind, encrypted)
}

// resealed is of with other encrypted bytes, their MAC and their hash right.
func resealed(of sealed, kind whatsmeow.MediaType, encrypted []byte) sealed {
	keys := hkdfutil.SHA256(of.key, nil, []byte(kind), 112)
	mac := hmac.New(sha256.New, keys[48:80])
	mac.Write(keys[:16])
	mac.Write(encrypted)
	of.bytes = append(bytes.Clone(encrypted), mac.Sum(nil)[:10]...)
	of.seal = sumOf(of.bytes)
	return of
}

func sumOf(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}

// document is a message that brings the file, declared so large.
func (f sealed) document(id string, declared int) any {
	return messageFrom(anaJID, id, &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
		Mimetype: proto.String("application/pdf"), FileName: proto.String("contrato.pdf"), Caption: proto.String("firmado"),
		FileLength: proto.Uint64(uint64(declared)), DirectPath: proto.String(f.path), MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal,
	}})
}

// mediaServers are WhatsApp's, as a session's own client asks them.
type mediaServers struct {
	mu    sync.Mutex
	files map[string][]byte
	asked atomic.Int32
	// answers in their place, when a test says so
	instead http.HandlerFunc
}

func (s *mediaServers) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.asked.Add(1)
	s.mu.Lock()
	file, ok := s.files[r.URL.Path]
	instead := s.instead
	s.mu.Unlock()
	switch {
	case instead != nil:
		instead(w, r)
	case !ok:
		w.WriteHeader(http.StatusNotFound)
	default:
		w.Header().Set("Content-Length", fmt.Sprint(len(file)))
		_, _ = w.Write(file)
	}
}

func (s *mediaServers) has(files ...sealed) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, file := range files {
		path, _, _ := strings.Cut(file.path, "?")
		s.files[path] = file.bytes
	}
}

// servedBy has a session's own client find servers where WhatsApp's answer says, as it does
// once it is connected: everything after that, whatsmeow's, is as it is in production.
func servedBy(t *testing.T, client *whatsmeow.Client) *mediaServers {
	t.Helper()
	servers := &mediaServers{files: map[string][]byte{}}
	cdn := httptest.NewTLSServer(servers)
	t.Cleanup(cdn.Close)
	client.SetMediaHTTPClient(&http.Client{Transport: mediaTransport{cdn.Client().Transport}})
	knows(client, strings.TrimPrefix(cdn.URL, "https://"))
	return servers
}

// knows sets the media servers a client was told of, none when it was not.
func knows(client *whatsmeow.Client, hosts ...string) {
	var told *whatsmeow.MediaConn
	if len(hosts) > 0 {
		told = &whatsmeow.MediaConn{TTL: 3600, FetchedAt: time.Now()}
		for _, host := range hosts {
			told.Hosts = append(told.Hosts, whatsmeow.MediaConnHost{Hostname: host})
		}
	}
	field := reflect.ValueOf(client).Elem().FieldByName("mediaConnCache")
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(told))
}

// linkedClient is a session's own client that says it has its link.
type linkedClient struct{ *whatsmeow.Client }

func (linkedClient) IsConnected() bool { return true }

// lazyHarness is a session that pulls, with its own client and the media servers it asks.
func lazyHarness(t *testing.T, store string) (*Manager, *Session, *httptest.Server, *mediaServers) {
	t.Helper()
	m, server := compatServer(t, openStore(t, store), &Config{})
	device := linkedDevice(t, m.store, ownNumber, 1)
	session := m.register(device, &SessionMapping{DeviceJID: device.ID.String(), OrganizationID: "org", Address: ownNumber, Delivery: deliveryPull})
	return m, session, server, servedBy(t, session.Client)
}

// triesAt is the tries counted on the one medium of the store.
func triesAt(t *testing.T, m *Manager) (tries int) {
	t.Helper()
	if err := m.store.DB.QueryRow(`select tries from bridge_stream_media`).Scan(&tries); err != nil {
		t.Fatal(err)
	}
	return tries
}

// Whatever kind of file a message brings, nothing of it is downloaded as the message comes:
// its item says where to ask, and the GET answers the bytes that were sent, opened with the
// message's key, as often as it is asked and in the piece it is asked for, until the item is
// acknowledged. What the store keeps meanwhile is where the file is. Catches a kind whose key
// is not the one WhatsApp sealed it with, and a file that goes through the store.
func TestAFileIsFetchedWhenItIsAskedFor(t *testing.T) {
	file := bytes.Repeat([]byte("the file itself "), 1000)
	kinds := map[string]struct {
		kind    whatsmeow.MediaType
		message func(sealed) *waE2E.Message
	}{
		"image": {whatsmeow.MediaImage, func(f sealed) *waE2E.Message {
			return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal}}
		}},
		"voice": {whatsmeow.MediaAudio, func(f sealed) *waE2E.Message {
			return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{Mimetype: proto.String("audio/ogg"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal, PTT: proto.Bool(true)}}
		}},
		"video": {whatsmeow.MediaVideo, func(f sealed) *waE2E.Message {
			return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal}}
		}},
		"round": {whatsmeow.MediaVideo, func(f sealed) *waE2E.Message {
			return &waE2E.Message{PtvMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal}}
		}},
		"document": {whatsmeow.MediaDocument, func(f sealed) *waE2E.Message {
			return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{Mimetype: proto.String("application/pdf"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal}}
		}},
		"sticker": {whatsmeow.MediaImage, func(f sealed) *waE2E.Message {
			return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{Mimetype: proto.String("image/webp"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, MediaKey: f.key, FileSHA256: f.sum, FileEncSHA256: f.seal}}
		}},
		// a channel's file is not sealed: its hash is all there is of it
		"unsealed": {whatsmeow.MediaImage, func(f sealed) *waE2E.Message {
			return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg"), FileLength: proto.Uint64(16000),
				DirectPath: &f.path, FileSHA256: f.sum}}
		}},
	}
	eachEngine(t, func(t *testing.T, newStore func() string) {
		m, session, server, servers := lazyHarness(t, newStore())
		key := session.key().String()
		for name, is := range kinds {
			sent := sealFile(is.kind, "/v/"+name, file)
			if name == "unsealed" {
				sent.bytes = file
			}
			servers.has(sent)
			servers.asked.Store(0)
			handled(t, m, session, messageFrom(anaJID, "M-"+name, is.message(sent)))
			part, items := owedPart(t, m, session), readStream(t, m.stream, key, "", 0)
			if servers.asked.Load() != 0 || part.Type != "file" || part.File == nil || part.File.Size != 16000 || !strings.HasPrefix(part.File.URI, "media/") {
				t.Errorf("%s arrived as %+v, its file asked for %d times", name, part.File, servers.asked.Load())
				continue
			}
			for range 2 {
				if resp, data := getMedium(t, server, session, part.File.URI); resp.StatusCode != http.StatusOK || !bytes.Equal(data, file) {
					t.Errorf("%s: %d, %d bytes: %.200s", name, resp.StatusCode, len(data), data)
				}
			}
			req, _ := http.NewRequest(http.MethodGet, server.URL+"/sessions/"+key+"/"+part.File.URI, nil)
			req.Header.Set("Authorization", "Bearer t")
			req.Header.Set("Range", "bytes=4-7")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			if data, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusPartialContent || string(data) != "file" {
				t.Errorf("%s: a piece of it: %d %q", name, resp.StatusCode, data)
			}
			resp.Body.Close()

			var keeps int
			if err := m.store.DB.QueryRow(`select count(*) from bridge_stream_media
				where data is null and tries = 0 and length(source) < 1000`).Scan(&keeps); err != nil || keeps != 1 {
				t.Errorf("%s: the store keeps more of the file than where it is (%v): %v", name, err, rows(t, m, "bridge_stream_media"))
			}
			readStream(t, m.stream, key, items[len(items)-1].Cursor, 0)
			resp, data := getMedium(t, server, session, part.File.URI)
			if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "gone" {
				t.Errorf("%s, once its item is acknowledged: %d %s", name, resp.StatusCode, data)
			}
		}
	})
}

// A 50 MB file is sent, told of, fetched whole and acknowledged, and no more crosses the
// line between the bridge and its store than its messages take. Catches the file's bytes in
// any statement, which the store's server holds several times over while it reads them.
func TestNoStatementCarriesAFile(t *testing.T) {
	server := os.Getenv(testPostgresEnv)
	if server == "" {
		t.Skip(testPostgresEnv + " is unset")
	}
	through, carried := countedLine(t, freshDatabase(t, server))
	m, session, api, servers := lazyHarness(t, through)
	file := make([]byte, STREAM_MEDIA_MAX)
	_, _ = rand.Read(file)
	sent := sealFile(whatsmeow.MediaDocument, "/v/large", file)
	servers.has(sent)

	before := carried.Load()
	handled(t, m, session, sent.document("D1", len(file)))
	resp, data := getMedium(t, api, session, uriOf(t, m, session))
	if resp.StatusCode != http.StatusOK || !bytes.Equal(data, file) {
		t.Fatalf("the file: %d, %d bytes", resp.StatusCode, len(data))
	}
	items := readStream(t, m.stream, session.key().String(), "", 0)
	readStream(t, m.stream, session.key().String(), items[0].Cursor, 0)
	took := carried.Load() - before
	t.Logf("a file of %d bytes, told of, read and acknowledged: %d bytes to and from Postgres", len(file), took)
	if took > 256<<10 {
		t.Errorf("%d bytes went to and from the store", took)
	}
}

// countedLine is a line to the Postgres database at url that counts what crosses it.
func countedLine(t *testing.T, address string) (through string, carried *atomic.Int64) {
	t.Helper()
	to, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	carried = &atomic.Int64{}
	far := to.Host
	carry := func(from, to net.Conn) {
		defer to.Close()
		piece := make([]byte, 64<<10)
		for {
			n, err := from.Read(piece)
			carried.Add(int64(n))
			if _, failed := to.Write(piece[:n]); err != nil || failed != nil {
				return
			}
		}
	}
	go func() {
		for {
			near, err := listener.Accept()
			if err != nil {
				return
			}
			there, err := net.Dial("tcp", far)
			if err != nil {
				near.Close()
				continue
			}
			go carry(near, there)
			go carry(there, near)
		}
	}()
	line := *to
	line.Host = listener.Addr().String()
	return line.String(), carried
}

// A file larger than its reader takes, or than the bridge serves, is refused by the size its
// sender declared with none of it downloaded; one that declared less than it is, is refused
// all the same, and never answered cut. Its message tells of it either way. Catches a sender's
// word taken for the file's size, and a reader handed a piece of a file as the whole.
func TestAMediumLargerThanIsTakenIsNeverAnswered(t *testing.T) {
	file := bytes.Repeat([]byte("%PDF"), 100)
	for name, test := range map[string]struct {
		declared int
		length   int64 // what the servers send instead of the file
		asks     string
		status   int
		size     int
		asked    int32
	}{
		"as large as is taken":           {declared: 400, asks: "?max_bytes=400", status: http.StatusOK, asked: 1},
		"declared larger than is taken":  {declared: 400, asks: "?max_bytes=399", status: http.StatusRequestEntityTooLarge, size: 400},
		"declared larger than is served": {declared: 2 << 30, status: http.StatusRequestEntityTooLarge, size: 2 << 30},
		"asked for more than is served":  {declared: STREAM_MEDIA_MAX + 1, asks: "?max_bytes=999999999", status: http.StatusRequestEntityTooLarge, size: STREAM_MEDIA_MAX + 1},
		// read again with the most there is, once it is larger than it declared
		"larger than it declared, and taken": {declared: 10, asks: "?max_bytes=400", status: http.StatusOK, asked: 2},
		"undeclared, and taken":              {declared: 0, status: http.StatusOK, asked: 1},
		"larger than it declared and than is taken": {declared: 10, asks: "?max_bytes=300",
			status: http.StatusRequestEntityTooLarge, size: 400, asked: 2},
		"without end": {declared: 10, length: -1, status: http.StatusRequestEntityTooLarge, size: STREAM_MEDIA_MAX + 1, asked: 2},
	} {
		t.Run(name, func(t *testing.T) {
			m, session, server, servers := lazyHarness(t, t.TempDir()+"/bridge.db")
			sent := sealFile(whatsmeow.MediaDocument, "/v/file", file)
			servers.has(sent)
			if test.length < 0 {
				servers.instead = func(w http.ResponseWriter, _ *http.Request) { _, _ = io.Copy(w, zeros{}) }
			}
			handled(t, m, session, sent.document("D1", test.declared))
			part := owedPart(t, m, session)
			if part.Type != "file" || part.Text != "firmado" || part.File.Name != "contrato.pdf" || part.File.Size != int64(test.declared) || part.File.URI == "" {
				t.Fatalf("arrived as %+v, its file %+v", part, part.File)
			}
			resp, data := getMedium(t, server, session, part.File.URI+test.asks)
			if resp.StatusCode != test.status || servers.asked.Load() != test.asked {
				t.Fatalf("answered %d, asked for %d times: %.200s", resp.StatusCode, servers.asked.Load(), data)
			}
			if test.status == http.StatusOK {
				if !bytes.Equal(data, file) {
					t.Errorf("%d bytes of %d", len(data), len(file))
				}
				return
			}
			var refusal struct {
				Code string `json:"code"`
				Size int    `json:"size"`
			}
			if err := json.Unmarshal(data, &refusal); err != nil || refusal.Code != "too_large" || refusal.Size != test.size {
				t.Errorf("refused with %s, want too_large and %d", data, test.size)
			}
		})
	}
}

// owedParts is what the messages of the session's stream say, all of them owed still.
func owedParts(t *testing.T, m *Manager, session *Session) (parts []MessageContent) {
	t.Helper()
	for _, item := range readStream(t, m.stream, session.key().String(), "", 0) {
		var batch WebhookBatch
		if item.Type != itemBatch {
			continue
		}
		if err := json.Unmarshal(item.Body, &batch); err != nil {
			t.Fatal(err)
		}
		for _, message := range batch.Messages {
			parts = append(parts, message.Content)
		}
	}
	return parts
}

// owedPart is what the last of them says.
func owedPart(t *testing.T, m *Manager, session *Session) MessageContent {
	t.Helper()
	parts := owedParts(t, m, session)
	if len(parts) == 0 {
		t.Fatal("the stream holds no message")
	}
	return parts[len(parts)-1]
}

// uriOf is the uri of the file that message brings.
func uriOf(t *testing.T, m *Manager, session *Session) string {
	t.Helper()
	part := owedPart(t, m, session)
	if part.File == nil || part.File.URI == "" {
		t.Fatalf("a message arrived as %+v, with no file to ask for", part)
	}
	return part.File.URI
}

// What fails for good answers gone, and its reader goes on without the file; what clears by
// itself answers as such, and its reader asks again. Neither says the file's link, which is
// signed. Catches a file its sender made up, asked for until the window ends with everything
// after it waiting; and one given up on for ever because WhatsApp was out for a minute.
func TestAMediumIsGoneOnlyForGood(t *testing.T) {
	file := bytes.Repeat([]byte("%PDF"), 100)
	good := sealFile(whatsmeow.MediaDocument, "/v/file", file)
	other := sealFile(whatsmeow.MediaDocument, "/v/file", []byte("another"))
	with := func(change func(*sealed)) sealed {
		changed := good
		change(&changed)
		return changed
	}
	status := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "0") // whatsmeow asks a few times itself, and waits so long between them
			w.WriteHeader(code)
		}
	}
	gone, upstream := [2]any{http.StatusNotFound, "gone"}, [2]any{http.StatusServiceUnavailable, "upstream"}
	for name, test := range map[string]struct {
		sent    sealed
		instead http.HandlerFunc
		want    [2]any
	}{
		// the media servers no longer have it, or never will
		"expired":    {good, status(http.StatusForbidden), gone},
		"not found":  {good, status(http.StatusNotFound), gone},
		"deleted":    {good, status(http.StatusGone), gone},
		"no request": {good, status(http.StatusBadRequest), gone},
		// the message does not describe what they have
		"another file":          {with(func(f *sealed) { f.sum = other.sum }), nil, gone},
		"another sealed":        {with(func(f *sealed) { f.seal = other.seal }), nil, gone},
		"another key":           {with(func(f *sealed) { f.key = other.key }), nil, gone},
		"no file under it":      {resealed(good, whatsmeow.MediaDocument, bytes.Repeat([]byte{7}, 32)), nil, gone},
		"no block of a file":    {resealed(good, whatsmeow.MediaDocument, []byte("abc")), nil, gone},
		"shorter than its seal": {with(func(f *sealed) { f.bytes = []byte("abc"); f.seal = sumOf(f.bytes) }), nil, gone},
		"unsealed, another":     {with(func(f *sealed) { f.seal, f.key = nil, nil }), nil, gone},
		"no path":               {with(func(f *sealed) { f.path = "" }), nil, gone},
		"a path that is none":   {with(func(f *sealed) { f.path = "v/file?" + signature }), nil, gone},
		"a hash that is none":   {with(func(f *sealed) { f.seal = []byte("abc") }), nil, gone},
		// WhatsApp's trouble, or the line's
		"their failure": {good, status(http.StatusInternalServerError), upstream},
		"they are out":  {good, status(http.StatusServiceUnavailable), upstream},
		"too many asks": {good, status(http.StatusTooManyRequests), upstream},
		"too slow":      {good, status(http.StatusRequestTimeout), upstream},
		"cut halfway": {good, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(len(good.bytes)))
			_, _ = w.Write(good.bytes[:100])
		}, upstream},
		"stalled": {good, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(good.bytes[:100])
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}, upstream},
	} {
		t.Run(name, func(t *testing.T) {
			setFor(t, &DOWNLOAD_STALL, 500*time.Millisecond)
			m, session, server, servers := lazyHarness(t, t.TempDir()+"/bridge.db")
			m.wire = func(*Session) waWire { return linkedClient{session.Client} }
			servers.has(test.sent)
			servers.instead = test.instead
			handled(t, m, session, test.sent.document("D1", len(file)))
			uri := uriOf(t, m, session)
			resp, data := getMedium(t, server, session, uri)
			if code, _ := refusalOf(t, data); resp.StatusCode != test.want[0] || code != test.want[1] {
				t.Errorf("answered %d %s, want %v", resp.StatusCode, data, test.want)
			}
			if bytes.Contains(data, []byte(signature)) || bytes.Contains(data, []byte("127.0.0.1")) {
				t.Errorf("the answer says the file's link: %s", data)
			}
			failed := 0 // a try that says something of the file, and not that it is gone, stays counted
			if test.want == upstream && name != "too many asks" {
				failed = 1
			}
			if tries := triesAt(t, m); tries != failed {
				t.Errorf("%d tries are counted, want %d", tries, failed)
			}
			if test.want != upstream {
				return
			}
			servers.mu.Lock()
			servers.instead = nil
			servers.mu.Unlock()
			if resp, data := getMedium(t, server, session, uri); resp.StatusCode != http.StatusOK || !bytes.Equal(data, file) {
				t.Errorf("asked for again once it cleared: %d %.200s", resp.StatusCode, data)
			}
		})
	}

	// a path no link can have, which the library takes 15 seconds to give up on
	_, err := http.NewRequest(http.MethodGet, "https://mmg.example/v/\x7f?"+signature, nil)
	if why := noFile(fmt.Errorf("failed to prepare request: %w", err)); why == "" || strings.Contains(why, signature) {
		t.Errorf("a path that does not parse is gone for %q", why)
	}

	// a line that is cut, whose error quotes the link, and which the library tries for as long
	m, session, server, _ := readServer(t, &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
		return nil, fmt.Errorf("failed to download media from last host: %w",
			&url.Error{Op: "Get", URL: "https://mmg.example/v/file?" + signature, Err: io.ErrUnexpectedEOF})
	}})
	uri, err := m.stream.KeepMedium(session.key().String(), StreamMedium{Size: 4, Source: mediumSource{Kind: string(whatsmeow.MediaDocument)}})
	if err != nil {
		t.Fatal(err)
	}
	resp, data := getMedium(t, server, session, uri)
	if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "upstream" || bytes.Contains(data, []byte(signature)) {
		t.Errorf("a line that was cut: %d %s", resp.StatusCode, data)
	}
}

// A message whose file the store does not take is left for WhatsApp to deliver again, and
// comes with it then. Catches a message told of without its file for a store that was out a
// moment, which no reader can ask for any more.
func TestAMessageWhoseFileIsNotKeptComesAgain(t *testing.T) {
	m, session, _, servers := lazyHarness(t, t.TempDir()+"/bridge.db")
	file := []byte("%PDF")
	sent := sealFile(whatsmeow.MediaDocument, "/v/file", file)
	servers.has(sent)
	if _, err := m.store.DB.Exec(`create trigger refuse before insert on bridge_stream_media
		begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	if m.handleEvent(session, sent.document("D1", len(file))) {
		t.Error("the message was reported handled")
	}
	if parts := owedParts(t, m, session); len(parts) != 0 {
		t.Errorf("it is told of already, as %+v", parts)
	}
	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	handled(t, m, session, sent.document("D1", len(file)))
	uriOf(t, m, session)
}

// A session with no link cannot ask where the media servers are, and one whose keys do not
// open asks for nothing: both clear. One that ended does not: its media went with it. A
// store that does not take the try is the bridge's own trouble, and the file is not touched.
func TestAMediumsSessionSaysWhatItsAnswerIs(t *testing.T) {
	m, session, server, servers := lazyHarness(t, t.TempDir()+"/bridge.db")
	sent := sealFile(whatsmeow.MediaDocument, "/v/file", []byte("%PDF"))
	servers.has(sent)
	handled(t, m, session, sent.document("D1", 4))
	uri := uriOf(t, m, session)
	says := func(when string, status int, code string) {
		t.Helper()
		resp, data := getMedium(t, server, session, uri)
		if got, _ := refusalOf(t, data); resp.StatusCode != status || got != code {
			t.Errorf("%s: %d %s, want %d %s", when, resp.StatusCode, data, status, code)
		}
	}
	session.locked.Store(true)
	says("a locked session", http.StatusServiceUnavailable, "keys_unavailable")
	session.locked.Store(false)

	if _, err := m.store.DB.Exec(`create trigger refuse before update on bridge_stream_media begin select raise(abort, 'refused'); end`); err != nil {
		t.Fatal(err)
	}
	says("a store that takes no writes", http.StatusInternalServerError, "internal")
	if _, err := m.store.DB.Exec(`drop trigger refuse`); err != nil {
		t.Fatal(err)
	}
	if servers.asked.Load() != 0 {
		t.Errorf("the file was asked for %d times", servers.asked.Load())
	}

	knows(session.Client)
	says("a session with no link", http.StatusServiceUnavailable, "not_connected")

	m.mu.Lock()
	delete(m.sessions, session.key())
	m.mu.Unlock()
	says("a session that ended", http.StatusNotFound, "gone")
}

// A file that stops the process (out of memory, killed) is asked for again after every
// start, and is gone once it has done so MEDIUM_TRIES times: each try is in the store before
// the file is touched. Catches a poison file that stops the bridge for as long as its item is
// owed, and its reader never gets past it.
func TestAMediumThatStopsTheProcessIsGone(t *testing.T) {
	m, session, mapping := intakeHarness(t)
	over := make(chan struct{})
	defer close(over)
	touched := make(chan struct{}, 10)
	stops := func(*Session) waWire {
		return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
			touched <- struct{}{}
			<-over // the process is gone here: nothing after it runs
			return nil, errors.New("the process is gone")
		}}
	}
	handled(t, m, session, documentFrom("D1", 400))
	uri := uriOf(t, m, session)
	setFor(t, &readBudget, readBudget)
	for try := 1; try <= MEDIUM_TRIES; try++ {
		readBudget = &budget{small: newLane(READ_SMALL), large: newLane(READ_LARGE)} // each process's own
		m.wire = stops
		server := serverOf(t, m)
		key := session.key().String()
		go func() {
			req, _ := http.NewRequest(http.MethodGet, server.URL+"/sessions/"+key+"/"+uri, nil)
			req.Header.Set("Authorization", "Bearer t")
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
		select {
		case <-touched:
		case <-time.After(5 * time.Second):
			t.Fatalf("the file was not tried a %d. time", try)
		}
		if tries := triesAt(t, m); tries != try {
			t.Errorf("%d tries are counted in the %d.", tries, try)
		}
		m, session = restarted(t, m, mapping)
	}
	readBudget = &budget{small: newLane(READ_SMALL), large: newLane(READ_LARGE)}
	wire := &fakeWire{}
	m.wire = func(*Session) waWire { return wire }
	server := serverOf(t, m)
	for range 2 { // and stays so
		resp, data := getMedium(t, server, session, uri)
		if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusNotFound || code != "gone" ||
			!strings.Contains(string(data), "5 tries at it failed, or stopped the bridge") {
			t.Errorf("a file that stopped the process %d times: %d %s", MEDIUM_TRIES, resp.StatusCode, data)
		}
	}
	if n := wire.asked("Download"); n != 0 {
		t.Errorf("it was touched %d times more", n)
	}
}

// A file that keeps failing is gone after MEDIUM_TRIES tries, at the last of them and
// whatever restarts in between, and one that crawls at the first. A failure that says nothing
// of the file is no try at it: the session has no link, the servers take no more asks, the
// store does not take the try back. Catches a file nobody can have that holds all that comes
// after it until the window ends, and a good one lost for an account offline a while.
func TestAMediumThatKeepsFailingIsGone(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		file := bytes.Repeat([]byte("%PDF"), 100)
		sent := sealFile(whatsmeow.MediaDocument, "/v/file", file)
		m, session, server, servers := lazyHarness(t, newStore())
		answers := func(code int) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(code)
			}
		}
		instead := func(answer http.HandlerFunc) {
			servers.mu.Lock()
			defer servers.mu.Unlock()
			servers.instead = answer
		}
		says := func(uri, when string, status int, says string) {
			t.Helper()
			if resp, data := getMedium(t, server, session, uri); resp.StatusCode != status || !strings.Contains(string(data), says) {
				t.Fatalf("%s: %d %.200s, want %d %s", when, resp.StatusCode, data, status, says)
			}
		}
		execs := func(statement string) {
			if _, err := m.store.DB.Exec(statement); err != nil {
				t.Error(err)
			}
		}
		servers.has(sent)
		handled(t, m, session, sent.document("D1", len(file)))
		uri := uriOf(t, m, session)

		instead(answers(http.StatusInternalServerError))
		for range MEDIUM_TRIES + 1 {
			says(uri, "with no link", http.StatusServiceUnavailable, `"not_connected"`)
		}
		m.wire = func(*Session) waWire { return linkedClient{session.Client} }
		instead(answers(http.StatusTooManyRequests))
		for range MEDIUM_TRIES + 1 {
			says(uri, "too many asks", http.StatusServiceUnavailable, `"upstream"`)
		}
		instead(func(w http.ResponseWriter, _ *http.Request) {
			execs(`alter table bridge_stream_media rename to out_a_while`)
			_, _ = w.Write(sent.bytes)
		})
		for range MEDIUM_TRIES + 1 {
			says(uri, "a store that fails meanwhile", http.StatusOK, string(file))
			execs(`alter table out_a_while rename to bridge_stream_media`)
			if tries := triesAt(t, m); tries != 1 {
				t.Fatalf("the try the store did not take back, and no other, is counted: %d", tries)
			}
		}

		instead(answers(http.StatusInternalServerError))
		for range MEDIUM_TRIES - 1 {
			says(uri, "a file that fails", http.StatusServiceUnavailable, `"upstream"`)
			m.stream = &Stream{db: m.store.DB, log: waLog.Noop, lanes: m.stream.lanes, untaken: map[string]int{}} // the count is on its row
		}
		says(uri, "at the last try", http.StatusNotFound, `"gone"`)
		instead(nil)
		asked := servers.asked.Load()
		says(uri, "from then on", http.StatusNotFound, `"gone"`)
		if servers.asked.Load() != asked {
			t.Error("a file that is gone was asked for")
		}

		setFor(t, &DOWNLOAD_LONGEST, 300*time.Millisecond)
		instead(func(w http.ResponseWriter, r *http.Request) {
			for r.Context().Err() == nil {
				_, _ = w.Write([]byte("%"))
				w.(http.Flusher).Flush()
				time.Sleep(20 * time.Millisecond)
			}
		})
		handled(t, m, session, sent.document("D2", len(file)))
		crawls := uriOf(t, m, session)
		says(crawls, "a file that crawls", http.StatusNotFound, `"gone"`)
		instead(nil)
		says(crawls, "from then on", http.StatusNotFound, `"gone"`)
	})
}

// A file asked for by several at once is downloaded once, for them all, and one that waits
// for its room is no try yet. Catches a reader that asks again before its first try is over,
// or a busy bridge that restarts, taking an ordinary file for a poison one.
func TestReadersOfOneMediumAreOneTry(t *testing.T) {
	m, session, _ := intakeHarness(t)
	touched, let := make(chan struct{}, 10), make(chan struct{})
	m.wire = func(*Session) waWire {
		return &fakeWire{download: func(whatsmeow.DownloadableMessage) ([]byte, error) {
			touched <- struct{}{}
			<-let
			return []byte("%PDF"), nil
		}}
	}
	handled(t, m, session, documentFrom("D1", 4))
	uri, server := uriOf(t, m, session), serverOf(t, m)

	empty := filled(t, readBudget.small)
	var readers sync.WaitGroup
	const at = MEDIUM_TRIES + 2
	asking := func() (n int) {
		m.fetches.mu.Lock()
		defer m.fetches.mu.Unlock()
		for _, it := range m.fetches.of {
			n += it.asking
		}
		return n
	}
	for range at {
		readers.Go(func() {
			if resp, data := getMedium(t, server, session, uri); resp.StatusCode != http.StatusOK || string(data) != "%PDF" {
				t.Errorf("one of its readers has %d %s", resp.StatusCode, data)
			}
		})
	}
	for deadline := time.Now().Add(10 * time.Second); asking() != at; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d readers wait for it", asking(), at)
		}
	}
	if tries := triesAt(t, m); tries != 0 {
		t.Errorf("a file that waits has %d tries", tries)
	}
	empty()
	<-touched
	if tries := triesAt(t, m); tries != 1 {
		t.Errorf("%d readers at once are %d tries", at, tries)
	}
	close(let)
	readers.Wait()
	if tries := triesAt(t, m); tries != 0 || len(touched) != 0 {
		t.Errorf("a file everybody has read keeps %d tries, and was downloaded %d times more", tries, len(touched))
	}
}

// An answer begins within MEDIUM_ANSWER, whatever the file waits for, its room or its bytes,
// and the download goes on: whoever asks again has the file, downloaded once and none of its
// tries spent. One nobody comes back for is let go. Catches a proxy in between that gives up
// on a slow file, which starts over at each ask and is never had.
func TestASlowMediumIsThereWhenItIsAskedForAgain(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		file := bytes.Repeat([]byte("%PDF"), 100)
		sent := sealFile(whatsmeow.MediaDocument, "/v/file", file)
		for name, test := range map[string]struct {
			room, hangsUp, left bool
		}{
			"it waits for its room":  {room: true},
			"its bytes are slow":     {},
			"its reader hangs up":    {hangsUp: true},
			"nobody comes back":      {left: true},
			"no more than the bytes": {room: true, left: true},
		} {
			t.Run(name, func(t *testing.T) {
				setFor(t, &MEDIUM_ANSWER, 300*time.Millisecond)
				if test.left {
					setFor(t, &MEDIUM_KEPT, 50*time.Millisecond)
				}
				m, session, server, servers := lazyHarness(t, newStore())
				m.wire = func(*Session) waWire { return linkedClient{session.Client} }
				come, let := make(chan struct{}), func() {}
				if test.room {
					let = filled(t, readBudget.small)
					close(come)
				}
				servers.instead = func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Length", fmt.Sprint(len(sent.bytes)))
					_, _ = w.Write(sent.bytes[:100])
					w.(http.Flusher).Flush()
					<-come
					_, _ = w.Write(sent.bytes[100:])
				}
				handled(t, m, session, sent.document("D1", len(file)))
				uri := uriOf(t, m, session)
				if test.hangsUp {
					ctx, hangUp := context.WithTimeout(context.Background(), 100*time.Millisecond)
					defer hangUp()
					req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/sessions/"+session.key().String()+"/"+uri, nil)
					req.Header.Set("Authorization", "Bearer t")
					if resp, err := http.DefaultClient.Do(req); err == nil {
						resp.Body.Close()
						t.Fatalf("a file that has not come answered %d", resp.StatusCode)
					}
				} else {
					for range 2 {
						resp, data := getMedium(t, server, session, uri)
						if code, _ := refusalOf(t, data); resp.StatusCode != http.StatusServiceUnavailable || code != "upstream" || !strings.Contains(string(data), "ask again") {
							t.Fatalf("while it has not come: %d %.200s", resp.StatusCode, data)
						}
					}
				}
				if test.room {
					let()
				} else {
					close(come)
				}
				if !test.left {
					resp, data := getMedium(t, server, session, uri)
					for asks := 1; resp.StatusCode == http.StatusServiceUnavailable && asks < 30; asks++ { // a slow machine
						resp, data = getMedium(t, server, session, uri)
					}
					if resp.StatusCode != http.StatusOK || !bytes.Equal(data, file) {
						t.Errorf("asked for again: %d %.200s", resp.StatusCode, data)
					}
				}
				for deadline := time.Now().Add(10 * time.Second); servers.asked.Load() == 0 || used(readBudget.small) != 0 || triesAt(t, m) != 0; time.Sleep(time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("%d bytes and %d tries are left of it", used(readBudget.small), triesAt(t, m))
					}
				}
				if asked := servers.asked.Load(); asked != 1 {
					t.Errorf("it was downloaded %d times", asked)
				}
			})
		}
	})
}

// The bridge's stop ends the downloads under way, none of them its file's fault, before the
// store is let go. Catches a bridge that restarts over a few large files giving them up.
func TestAStopSpendsNoMediumsTry(t *testing.T) {
	m, session, server, servers := lazyHarness(t, t.TempDir()+"/bridge.db")
	m.wire = func(*Session) waWire { return linkedClient{session.Client} }
	setFor(t, &MEDIUM_ANSWER, 100*time.Millisecond)
	servers.instead = func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	sent := sealFile(whatsmeow.MediaDocument, "/v/file", []byte("%PDF"))
	handled(t, m, session, sent.document("D1", 4))
	uri := uriOf(t, m, session)
	getMedium(t, server, session, uri)
	if tries := triesAt(t, m); tries != 1 {
		t.Fatalf("a file on its way has %d tries", tries)
	}
	m.Stop()
	if tries := triesAt(t, m); tries != 0 || used(readBudget.small) != 0 {
		t.Errorf("%d tries and %d bytes are left of it", tries, used(readBudget.small))
	}
	asked := servers.asked.Load()
	if resp, _ := getMedium(t, server, session, uri); resp.StatusCode != http.StatusServiceUnavailable || servers.asked.Load() != asked {
		t.Errorf("a bridge that stops answers %d, and asks", resp.StatusCode)
	}
}

// What a store of v0.6.0's owes is not lost by the upgrade: the files it kept whole are
// answered from there until their items are acknowledged, their session ended or not, and what
// comes from then on is kept as where it is. Back on v0.6.0, whose own queries are these, what
// it keeps is served, and a file of this version's is an error to it and never an empty file,
// which its reader would store for good.
func TestAStoreOfV060(t *testing.T) {
	eachEngine(t, func(t *testing.T, newStore func() string) {
		path := newStore()
		before := openStore(t, path)
		bytesOf := "blob"
		if strings.HasPrefix(path, "postgres") {
			bytesOf = "bytea"
		}
		const key = ownNumber + "@org"
		v060 := `insert into bridge_stream_media (id, address, mime_type, name, data, stored_at) values ($1, $2, $3, $4, $5, $6)`
		for _, statement := range []struct {
			sql  string
			args []any
		}{
			{`drop table bridge_stream_media`, nil},
			{`create table bridge_stream_media (
				id        text primary key,
				address   text not null,
				item      bigint,
				mime_type text not null,
				name      text not null default '',
				data      ` + bytesOf + ` not null,
				stored_at bigint not null
			)`, nil},
			{v060, []any{"00000000000000aa", key, "application/pdf", "contrato.pdf", []byte("%PDF"), time.Now().UnixMilli()}},
		} {
			if _, err := before.DB.Exec(statement.sql, statement.args...); err != nil {
				t.Fatal(err)
			}
		}
		if err := NewStream(before.DB, waLog.Noop).Append(key, itemBatch, []byte(`{"uri":"media/00000000000000aa"}`)); err != nil {
			t.Fatal(err)
		}
		before.DB.Close()

		openStore(t, path).DB.Close() // twice: the second start finds it as this version left it
		m, session, server, servers := lazyHarness(t, path)
		old := func(when string) {
			t.Helper()
			resp, data := getMedium(t, server, session, "media/00000000000000aa")
			if resp.StatusCode != http.StatusOK || string(data) != "%PDF" || !strings.Contains(resp.Header.Get("Content-Disposition"), "contrato.pdf") {
				t.Errorf("%s, a file v0.6.0 kept: %d %q", when, resp.StatusCode, data)
			}
			resp, data = getMedium(t, server, session, "media/00000000000000aa?max_bytes=3")
			if resp.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(string(data), `"size":4`) {
				t.Errorf("%s, to a reader that takes 3 bytes of its 4: %d %s", when, resp.StatusCode, data)
			}
		}
		old("after the upgrade")
		sent := sealFile(whatsmeow.MediaDocument, "/v/file", []byte("%PDF new"))
		servers.has(sent)
		handled(t, m, session, sent.document("D1", 8))
		var id string
		if err := m.store.DB.QueryRow(`select id from bridge_stream_media where data is null`).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if resp, data := getMedium(t, server, session, "media/"+id); resp.StatusCode != http.StatusOK || string(data) != "%PDF new" {
			t.Errorf("a file that came after the upgrade: %d %q", resp.StatusCode, data)
		}

		// back on v0.6.0
		var size int64
		if err := m.store.DB.QueryRow(`select length(data) from bridge_stream_media where id = $1 and address = $2`, id, key).Scan(&size); err == nil {
			t.Errorf("v0.6.0 takes a file it has no bytes of for one of %d", size)
		}
		if _, err := m.store.DB.Exec(v060, "00000000000000bb", key, "application/pdf", "", []byte("back"), time.Now().UnixMilli()); err != nil {
			t.Errorf("v0.6.0 keeps no file in this version's store: %v", err)
		}
		if resp, data := getMedium(t, server, session, "media/00000000000000bb"); resp.StatusCode != http.StatusOK || string(data) != "back" {
			t.Errorf("a file kept on the way back: %d %q", resp.StatusCode, data)
		}

		m.mu.Lock()
		delete(m.sessions, session.key())
		m.mu.Unlock()
		old("its session ended")
		items := readStream(t, m.stream, key, "", 0)
		readStream(t, m.stream, key, items[0].Cursor, 0)
		if resp, _ := getMedium(t, server, session, "media/00000000000000aa"); resp.StatusCode != http.StatusNotFound {
			t.Errorf("once its item is acknowledged: %d", resp.StatusCode)
		}
	})
}

// A profile's picture is asked of WhatsApp when its reader asks: the profile costs one call,
// the picture's link and bytes nothing until then. One that cannot be had now is gone at the
// first ask, whatever for: taken off, hidden, refused, a flood, no link, a slow server. Only
// the bridge's own store that fails says to ask again. Catches a profile's reader that asks
// again for a picture, with the messages that come after it waiting.
func TestAProfilesPictureIsFetchedWhenItIsAskedFor(t *testing.T) {
	var serve atomic.Int32 // the status its link answers
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch code := int(serve.Load()); code {
		case http.StatusOK:
		case http.StatusGatewayTimeout: // says nothing
			<-r.Context().Done()
			return
		default:
			w.WriteHeader(code)
			return
		}
		_, _ = w.Write([]byte("jpeg"))
	}))
	defer cdn.Close()
	link := &types.ProfilePictureInfo{URL: cdn.URL + "/v/pic?" + signature, ID: "p1"}
	refused := func(code int) error { return &whatsmeow.IQError{Code: code, RawNode: &waBinary.Node{Tag: "iq"}} }
	for name, test := range map[string]struct {
		info   *types.ProfilePictureInfo
		err    error
		link   int
		asks   string
		before func(*Manager, *Session)
		status int
		says   string
	}{
		"there":                {info: link, status: http.StatusOK, says: "jpeg"},
		"larger than is taken": {info: link, asks: "?max_bytes=3", status: http.StatusRequestEntityTooLarge, says: `"size":4`},
		"taken off":            {err: whatsmeow.ErrProfilePictureNotSet, status: http.StatusNotFound, says: `"gone"`},
		"hidden":               {err: whatsmeow.ErrProfilePictureUnauthorized, status: http.StatusNotFound, says: `"gone"`},
		"refused":              {err: refused(400), status: http.StatusNotFound, says: `"gone"`},
		"its link is dead":     {info: link, link: http.StatusForbidden, status: http.StatusNotFound, says: `"gone"`},
		"flooded":              {err: refused(429), status: http.StatusNotFound, says: `"gone"`},
		"WhatsApp failed":      {err: refused(500), status: http.StatusNotFound, says: `"gone"`},
		"WhatsApp was silent":  {err: whatsmeow.ErrIQTimedOut, status: http.StatusNotFound, says: `"gone"`},
		"no link":              {err: whatsmeow.ErrNotConnected, status: http.StatusNotFound, says: `"gone"`},
		"its server failed":    {info: link, link: http.StatusBadGateway, status: http.StatusNotFound, says: `"gone"`},
		"its server is slow":   {info: link, link: http.StatusGatewayTimeout, status: http.StatusNotFound, says: `"gone"`},
		"a locked session": {info: link, before: func(_ *Manager, session *Session) { session.locked.Store(true) },
			status: http.StatusNotFound, says: `"gone"`},
		"the store fails": {info: link, before: func(m *Manager, _ *Session) {
			_, _ = m.store.DB.Exec(`create trigger refuse before update on bridge_stream_media begin select raise(abort, 'refused'); end`)
		}, status: http.StatusInternalServerError, says: `"internal"`},
	} {
		t.Run(name, func(t *testing.T) {
			if test.link == http.StatusGatewayTimeout {
				setFor(t, &PICTURE_ANSWER, 200*time.Millisecond)
			}
			serve.Store(int32(max(test.link, http.StatusOK)))
			var asked []string
			wire := &fakeWire{picture: func(jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
				asked = append(asked, fmt.Sprintf("%s %v", jid, params.Preview))
				return test.info, test.err
			}}
			m, session, server, _ := readServer(t, wire)
			uri := m.pictureOf(context.Background(), session, queuedPerson{address: anaJID.User, jid: anaJID}, "p1")
			if len(asked) != 0 || !strings.HasPrefix(uri, "media/") {
				t.Fatalf("the picture is %q, asked for with %v", uri, asked)
			}
			if test.before != nil {
				test.before(m, session)
			}
			resp, data := getMedium(t, server, session, uri+test.asks)
			m.fetches.running.Wait()
			if resp.StatusCode != test.status || !strings.Contains(string(data), test.says) || bytes.Contains(data, []byte(signature)) {
				t.Errorf("answered %d %s, want %d %s", resp.StatusCode, data, test.status, test.says)
			}
			if test.before == nil && (len(asked) == 0 || asked[0] != anaJID.String()+" true") {
				t.Errorf("WhatsApp was asked for %v, want ana's thumbnail", asked)
			}
			if test.status == http.StatusOK && (resp.Header.Get("Content-Type") != "image/jpeg" || !strings.Contains(resp.Header.Get("Content-Disposition"), anaJID.User+".jpg")) {
				t.Errorf("its headers are %v", resp.Header)
			}
		})
	}
}

// silentWire is a wire WhatsApp leaves some pictures unanswered on, as whatsmeow has it: it
// waits 75 seconds for each.
type silentWire struct {
	*fakeWire
	silent map[types.JID]bool
}

func (w silentWire) GetProfilePictureInfo(ctx context.Context, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
	if !w.silent[jid] {
		return w.fakeWire.GetProfilePictureInfo(ctx, jid, params)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(75 * time.Second):
		return nil, whatsmeow.ErrIQTimedOut
	}
}

// An item brings the profiles of 20 people, and WhatsApp leaves some of their pictures
// unanswered. Its reader is OpenBSP's: it asks for them one after another, takes the item
// once it has each or knows it gone, and is cut after 150 seconds, to be posted the item
// again and start over. So each such picture is waited for once, and briefly. An account
// that is offline waits for none, and spends none. Catches a few pictures nobody will miss
// holding an account's messages for half an hour.
func TestPicturesWhatsAppLeavesUnansweredHoldTheStreamOnce(t *testing.T) {
	const profiles = 20
	for _, test := range []struct {
		silent  int
		offline bool
		most    time.Duration
	}{
		{silent: 0, most: time.Second},
		{silent: 2, most: 31 * time.Second},
		{silent: 4, most: 61 * time.Second},
		{silent: profiles, most: 6 * time.Minute},
		{silent: 4, offline: true, most: time.Second},
	} {
		t.Run(fmt.Sprintf("%d unanswered, offline %v", test.silent, test.offline), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // on a clock that runs when everybody waits
				m, session := pullHarness(t)
				silent := map[types.JID]bool{}
				var uris []string
				for i := range profiles {
					jid := types.NewJID(fmt.Sprintf("54911000000%02d", i), types.DefaultUserServer)
					if test.silent > 0 && i%(profiles/test.silent) == 0 {
						silent[jid] = true
					}
					uris = append(uris, m.pictureOf(t.Context(), session, queuedPerson{address: jid.User, jid: jid}, "p1"))
				}
				there := func(string) ([]byte, error) { return []byte("jpeg"), nil }
				link := func(types.JID, *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
					return &types.ProfilePictureInfo{DirectPath: "/v/pic", ID: "p1"}, nil
				}
				m.wire = func(*Session) waWire { return silentWire{&fakeWire{picture: link, path: there}, silent} }
				if test.offline {
					m.wire = func(*Session) waWire {
						return &fakeWire{down: true, picture: func(types.JID, *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
							return nil, whatsmeow.ErrNotConnected
						}}
					}
				}
				routes := NewServer(&Config{BridgeToken: "t"}, m, waLog.Noop).routes()
				gets := func(ctx context.Context, uri string) int {
					req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/sessions/"+session.key().String()+"/"+uri, nil)
					req.Header.Set("Authorization", "Bearer t")
					answer := httptest.NewRecorder()
					routes.ServeHTTP(answer, req)
					return answer.Code
				}
				had := 0
				post := func() (taken bool) {
					ctx, cut := context.WithTimeout(t.Context(), 150*time.Second)
					defer cut()
					had = 0
					for _, uri := range uris {
						switch code := gets(ctx, uri); {
						case ctx.Err() != nil:
							return false
						case code == http.StatusOK:
							had++
						case code != http.StatusNotFound:
							t.Logf("a picture answered %d", code)
							return false
						}
					}
					return true
				}

				start, posts := time.Now(), 1
				for ; !post(); posts++ {
					if posts == 100 {
						t.Fatal("the item is never taken")
					}
					time.Sleep(deliveryWait(posts - 1))
				}
				held := time.Since(start)
				t.Logf("%d of %d pictures unanswered: the item is taken after %s, at post %d", test.silent, profiles, held.Round(time.Second), posts)
				if held > test.most {
					t.Errorf("the stream is held for %s, want %s at most", held, test.most)
				}
				want := profiles - test.silent
				if test.offline {
					want = 0
				}
				if had != want {
					t.Errorf("%d pictures were had, want %d", had, want)
				}
				if test.offline {
					m.wire = func(*Session) waWire { return &fakeWire{picture: link, path: there} }
					if !post() || had != profiles {
						t.Errorf("once the account is back, %d of %d pictures are had", had, profiles)
					}
				}
				time.Sleep(MEDIUM_KEPT) // what a reader that was cut left behind
				synctest.Wait()
			})
		})
	}
}
