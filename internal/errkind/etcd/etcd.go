// Package etcd tells the kinds of the errors of etcd and of its client.
package etcd

import (
	"errors"
	"slices"
	"strings"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/internal/errkind"
)

// sendLimitText is a part of the error of a request over MaxCallSendMsgSize. The
// client has not sent it.
const sendLimitText = "trying to send message larger than max"

//nolint:gochecknoglobals
var (
	unauthenticated = []error{rpctypes.ErrAuthFailed, rpctypes.ErrUserEmpty, rpctypes.ErrInvalidAuthToken}
	tooLarge        = []error{rpctypes.ErrRequestTooLarge, rpctypes.ErrTooManyOps}
	// With these errors etcd stops waiting for a change that was already
	// proposed to the cluster.
	unanswered = []error{
		rpctypes.ErrTimeout,
		rpctypes.ErrTimeoutDueToLeaderFail,
		rpctypes.ErrTimeoutDueToConnectionLost,
		rpctypes.ErrStopped,
		rpctypes.ErrLeaderChanged,
	}
)

// Mark adds the kind to the error, if it is known. The parameter writes says
// whether the request that has failed was sent and could change the storage.
func Mark(err error, writes bool) error {
	return errkind.Mark(kindOf(err), err, writes) //nolint:wrapcheck // It is the error of the caller.
}

func kindOf(err error) error {
	matches := func(target error) bool { return errors.Is(err, target) }

	var answer rpctypes.EtcdError

	switch {
	case matches(rpctypes.ErrPermissionDenied):
		return driver.ErrPermissionDenied
	case slices.ContainsFunc(unauthenticated, matches):
		return driver.ErrUnauthenticated
	case matches(rpctypes.ErrNoLeader):
		return driver.ErrNotLeader
	case slices.ContainsFunc(tooLarge, matches), strings.Contains(err.Error(), sendLimitText):
		return driver.ErrTooLarge
	case slices.ContainsFunc(unanswered, matches):
		return driver.ErrOutcomeUnknown
	case errors.As(err, &answer):
		// Etcd has answered with an error of its own: it has refused the request.
		return nil
	default:
		// The context has ended, or the connection was lost or could not be made:
		// there was no answer.
		return driver.ErrOutcomeUnknown
	}
}
