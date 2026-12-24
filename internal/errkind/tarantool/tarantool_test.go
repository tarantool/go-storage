package tarantool_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"

	"github.com/tarantool/go-storage/v2/driver"
	tarantoolkind "github.com/tarantool/go-storage/v2/internal/errkind/tarantool"
)

func refusal(code iproto.Error, text string) error {
	return tarantool.ServerError{Code: code, Msg: text, ExtendedInfo: nil}
}

func failure(code iproto.Error) error {
	return tarantool.ClientError{Code: code, Msg: "", Cause: nil}
}

// The texts are checked against a real Tarantool in driver/tcs, so here are
// mostly the errors that are hard to get and those that are to have no kind.
func TestMark(t *testing.T) {
	t.Parallel()

	const inOperation = "storage.lua:1: on_success error: storage.lua:2: operation 1 error: "

	tests := []struct {
		name     string
		err      error
		expected error
	}{
		{"no right", refusal(iproto.ER_ACCESS_DENIED, ""), driver.ErrPermissionDenied},
		{"wrong password", refusal(iproto.ER_CREDS_MISMATCH, ""), driver.ErrUnauthenticated},
		{"read-only", refusal(iproto.ER_READONLY, ""), driver.ErrNotLeader},
		{"read-only in an operation", refusal(iproto.ER_PROC_LUA,
			inOperation+"Can't modify data on a read-only instance - state is election follower"), driver.ErrNotLeader},
		{"no majority", refusal(iproto.ER_PROC_LUA,
			"storage.lua:1: bad storage status: disconnected"), driver.ErrNotLeader},
		{"no leader in the pool", pool.ErrNoRwInstance, driver.ErrNotLeader},
		{"large tuple", refusal(iproto.ER_MEMTX_MAX_TUPLE_SIZE, ""), driver.ErrTooLarge},
		{"large tuple in an operation", refusal(iproto.ER_PROC_LUA,
			inOperation+"Failed to allocate 9 bytes for tuple: tuple is too large. Check"), driver.ErrTooLarge},
		{"no confirmations", refusal(iproto.ER_SYNC_QUORUM_TIMEOUT, ""), driver.ErrOutcomeUnknown},
		{"rolled back", refusal(iproto.ER_SYNC_ROLLBACK, ""), driver.ErrOutcomeUnknown},
		{"deadline", fmt.Errorf("context is done: %w", context.DeadlineExceeded), driver.ErrOutcomeUnknown},
		{"canceled", fmt.Errorf("context is done: %w", context.Canceled), driver.ErrOutcomeUnknown},
		{"connection closed", failure(tarantool.CodeConnectionClosed), driver.ErrOutcomeUnknown},
		{"connection broken", failure(tarantool.CodeIoError), driver.ErrOutcomeUnknown},
		{"timeout", failure(tarantool.CodeTimeouted), driver.ErrOutcomeUnknown},
		{"answer that cannot be read", failure(tarantool.CodeProtocolError), driver.ErrOutcomeUnknown},

		{"not sent", failure(tarantool.CodeConnectionNotReady), nil},
		{"another code", refusal(iproto.ER_NO_SUCH_PROC, ""), nil},
		{"another error of the storage", refusal(iproto.ER_PROC_LUA, inOperation+`unknown cmd: "x"`), nil},
		{"a key that looks like an error", refusal(iproto.ER_PROC_LUA,
			inOperation+`invalid path: "Can't modify data on a read-only instance"`), nil},
		{"a value that cannot be encoded", errors.New("unknown operation"), nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tarantoolkind.Mark(tt.err, true)
			require.ErrorIs(t, err, tt.err)

			if tt.expected == nil {
				assert.Equal(t, tt.err, err)

				return
			}

			require.ErrorIs(t, err, tt.expected)

			// The outcome of a request that writes nothing is no question.
			read := tarantoolkind.Mark(tt.err, false)
			if errors.Is(tt.expected, driver.ErrOutcomeUnknown) {
				assert.Equal(t, tt.err, read)
			} else {
				assert.Equal(t, err, read)
			}
		})
	}
}
