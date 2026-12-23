package etcd_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/tarantool/go-storage/v2/driver"
	etcdkind "github.com/tarantool/go-storage/v2/internal/errkind/etcd"
)

func TestMark(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		expected error
	}{
		{"no right", rpctypes.ErrPermissionDenied, driver.ErrPermissionDenied},
		{"wrong password", rpctypes.ErrAuthFailed, driver.ErrUnauthenticated},
		{"no account", rpctypes.ErrUserEmpty, driver.ErrUnauthenticated},
		{"wrong token", rpctypes.ErrInvalidAuthToken, driver.ErrUnauthenticated},
		{"no leader", rpctypes.ErrNoLeader, driver.ErrNotLeader},
		{"large request", rpctypes.ErrRequestTooLarge, driver.ErrTooLarge},
		{"many operations", rpctypes.ErrTooManyOps, driver.ErrTooLarge},
		{"timeout", rpctypes.ErrTimeout, driver.ErrOutcomeUnknown},
		{"the leader has failed", rpctypes.ErrTimeoutDueToLeaderFail, driver.ErrOutcomeUnknown},
		{"the connection is lost", rpctypes.ErrTimeoutDueToConnectionLost, driver.ErrOutcomeUnknown},
		{"stopped", rpctypes.ErrStopped, driver.ErrOutcomeUnknown},
		{"deadline", context.DeadlineExceeded, driver.ErrOutcomeUnknown},
		{"no answer", errors.New("connection reset by peer"), driver.ErrOutcomeUnknown},

		{"duplicate key", rpctypes.ErrDuplicateKey, nil},
		{"no space", rpctypes.ErrNoSpace, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := etcdkind.Mark(tt.err, true)
			require.ErrorIs(t, err, tt.err)

			if tt.expected == nil {
				assert.Equal(t, tt.err, err)

				return
			}

			require.ErrorIs(t, err, tt.expected)

			// The outcome of a request that writes nothing is no question.
			read := etcdkind.Mark(tt.err, false)
			if errors.Is(tt.expected, driver.ErrOutcomeUnknown) {
				assert.Equal(t, tt.err, read)
			} else {
				assert.Equal(t, err, read)
			}
		})
	}
}
