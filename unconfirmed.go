package main

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
)

// unconfirmed is a call that left the bridge and whose outcome nobody can tell:
// WhatsApp took it and the line dropped, or it never answered, or it failed halfway.
// It is not a refusal, and says so: 504, and nothing about having been sent (API.md,
// Errors).
type unconfirmed struct{ cause error }

func (e *unconfirmed) Error() string {
	return "WhatsApp may have done it, and its answer was lost: " + e.cause.Error()
}

func (e *unconfirmed) Unwrap() error { return e.cause }

// changing makes a call that changes something at WhatsApp, under the account's limits
// (limits.go). One that left and that WhatsApp neither did nor refused is unconfirmed.
func (m *Manager) changing(ctx context.Context, session *Session, family callFamily, call func() error) error {
	return m.limited(ctx, session, family, 0, func() error {
		if !m.wireOf(session).IsConnected() {
			return whatsmeow.ErrNotConnected // it went while the call waited for its limit
		}
		err := call()
		if mayHaveHappened(err) {
			return &unconfirmed{cause: err}
		}
		return err
	})
}

// What the library's errors begin with when the call they end never left: a step before
// the send failed, reading the chat's people, their devices or their keys, or the send's
// own frame was not written.
const (
	failedBefore  = "failed to get "
	failedToWrite = "failed to send message node: "
	// And when WhatsApp did it, and its effect could not be read back.
	failedAfter = "failed to fetch app state after sending update"
)

// mayHaveHappened is whether a call that failed may have been done all the same. The
// library does not say whether a call left, so what it leaves in doubt counts as gone: a
// link lost under a call reads as one that was not there for it.
func mayHaveHappened(err error) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	switch {
	case strings.HasPrefix(text, failedBefore):
		return false
	case strings.HasPrefix(text, failedToWrite):
		// one whose caller hung up is written all the same
		return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	case strings.HasPrefix(text, failedAfter):
		return true
	case errors.Is(err, whatsmeow.ErrServerReturnedError):
		// WhatsApp's own word on a message, its code last
		return strings.HasPrefix(text[strings.LastIndexByte(text, ' ')+1:], "5")
	}
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) {
		return iq.Code < http.StatusBadRequest || iq.Code >= http.StatusInternalServerError
	}
	// an answer that came, and does not read
	var (
		missing *whatsmeow.ElementMissingError
		unread  waBinary.ErrorList
	)
	return errors.As(err, &missing) || errors.As(err, &unread) || transientSendError(err)
}
