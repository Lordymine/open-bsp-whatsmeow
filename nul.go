package main

import (
	"bytes"
	"context"
	"database/sql/driver"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow/types"
)

// WhatsApp carries whatever a client writes in a text, a NUL or bytes that are no UTF-8
// too, and Postgres refuses both in any text, a consumer's database as much as the
// bridge's. So they come off where the words leave the bridge's hands: on their way to a
// consumer (plainJSON, plainWriter, and a file's type and name) and to Postgres,
// whatsmeow's own tables with it (plainPostgres).
//
// Not as they arrive, because WhatsApp computes on them as they were written: a vote names
// the options it picks by their hash, and a message's id is in the key that opens the votes
// and the edits of it.

// plainText is words with no NUL, each byte that is no UTF-8 replaced as json.Marshal
// replaces it, so an id reads the same in the store as at the consumer.
func plainText(words string) string {
	if !utf8.ValidString(words) {
		words = string([]rune(words))
	}
	return strings.ReplaceAll(words, "\x00", "")
}

// jsonNUL takes a NUL out of what json.Marshal wrote. A backslash of the text's own is
// written as two, and is passed over so: what follows it is no escape.
var jsonNUL = strings.NewReplacer(`\\`, `\\`, `\u0000`, "")

// plainJSON is encoded, as json.Marshal wrote it, with its texts plain.
func plainJSON(encoded []byte) []byte {
	if !bytes.Contains(encoded, []byte(`\u0000`)) {
		return encoded
	}
	return []byte(jsonNUL.Replace(string(encoded)))
}

// plainWriter has a json.Encoder, which writes a value whole, write plainJSON to w.
type plainWriter struct{ w io.Writer }

func (p plainWriter) Write(encoded []byte) (int, error) {
	if _, err := p.w.Write(plainJSON(encoded)); err != nil {
		return 0, err
	}
	return len(encoded), nil
}

// plainPostgres connects to Postgres with every text a statement is given plain.
type plainPostgres struct{ driver.Connector }

func (p plainPostgres) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := p.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return plainConn{conn.(*stdlib.Conn)}, nil
}

type plainConn struct{ *stdlib.Conn }

func (c plainConn) CheckNamedValue(arg *driver.NamedValue) error {
	if jid, ok := arg.Value.(types.JID); ok {
		value, err := jid.Value()
		if err != nil {
			return err
		}
		arg.Value = value
	}
	if words, ok := arg.Value.(string); ok {
		arg.Value = plainText(words)
	}
	return c.Conn.CheckNamedValue(arg)
}
