// Package tarantool tells the kinds of the errors of Tarantool and of its connector.
package tarantool

import (
	"context"
	"errors"
	"regexp"

	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"
	_ "github.com/tarantool/go-tarantool/v3/uuid" // It decodes the UUID of the leader in the errors of Tarantool.

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/internal/errkind"
)

// The errors that the config storage raises inside of a transaction have one
// code for all of them, ER_PROC_LUA, and only the text tells them apart. These
// are all the texts that are known here. Each one is checked against a real
// Tarantool in driver/tcs.
var (
	// An operation that writes was sent to an instance that is not the leader.
	// The operations before it, if any, are rolled back.
	readOnlyText = regexp.MustCompile(`operation \d+ error: Can't modify data on a read-only instance`)
	// The instance has lost the majority. It is found out before anything is done.
	disconnectedText = regexp.MustCompile(`: bad storage status: \w+$`)
	// A value is larger than memtx.max_tuple_size.
	tooLargeText = regexp.MustCompile(`operation \d+ error: Failed to allocate \d+ bytes for tuple: tuple is too large`)
)

// Mark adds the kind to the error, if it is known. The parameter writes says
// whether the request that has failed was sent and could change the storage.
func Mark(err error, writes bool) error {
	return errkind.Mark(kindOf(err), err, writes) //nolint:wrapcheck // It is the error of the caller.
}

func kindOf(err error) error {
	var refusal tarantool.ServerError
	if errors.As(err, &refusal) {
		return kindOfRefusal(refusal)
	}

	switch {
	// The pool has not sent the request to anybody.
	case errors.Is(err, pool.ErrNoRwInstance), errors.Is(err, pool.ErrNoHealthyInstance):
		return driver.ErrNotLeader
	case errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, tarantool.ErrTimeouted),
		errors.Is(err, tarantool.ErrConnectionClosed),
		errors.Is(err, tarantool.ErrIoError),
		errors.Is(err, tarantool.ErrProtocolError):
		return driver.ErrOutcomeUnknown
	default:
		return nil
	}
}

func kindOfRefusal(refusal tarantool.ServerError) error {
	switch refusal.Code { //nolint:exhaustive // The others have no kind.
	case iproto.ER_ACCESS_DENIED:
		return driver.ErrPermissionDenied
	case iproto.ER_CREDS_MISMATCH:
		return driver.ErrUnauthenticated
	case iproto.ER_READONLY:
		return driver.ErrNotLeader
	case iproto.ER_MEMTX_MAX_TUPLE_SIZE:
		return driver.ErrTooLarge
	case iproto.ER_SYNC_QUORUM_TIMEOUT, iproto.ER_SYNC_ROLLBACK:
		// The leader has given the transaction up. But the others may have
		// received it, and then the next leader carries it out.
		return driver.ErrOutcomeUnknown
	case iproto.ER_PROC_LUA:
		return kindOfText(refusal.Msg)
	default:
		return nil
	}
}

func kindOfText(text string) error {
	switch {
	case readOnlyText.MatchString(text), disconnectedText.MatchString(text):
		return driver.ErrNotLeader
	case tooLargeText.MatchString(text):
		return driver.ErrTooLarge
	default:
		return nil
	}
}
