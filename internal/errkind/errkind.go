// Package errkind has what the drivers share to give their errors a kind.
package errkind

import (
	"errors"
	"fmt"

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/operation"
)

// Mark adds the kind to the error, if there is one. The native error stays in
// the chain. The parameter writes says whether the request that has failed was
// sent and could change the storage: if not, its outcome is no question.
//
// An error with ErrNotLeader stays as it is. It comes from a client that has not
// found a leader, and what is under it is only the reason.
func Mark(kind, err error, writes bool) error {
	if kind == nil || errors.Is(err, driver.ErrNotLeader) {
		return err
	}

	if !writes && errors.Is(kind, driver.ErrOutcomeUnknown) {
		return err
	}

	return fmt.Errorf("%w: %w", kind, err)
}

// Writes reports whether any of the operations changes the storage.
func Writes(branches ...[]operation.Operation) bool {
	for _, branch := range branches {
		for _, op := range branch {
			if op.Type() != operation.TypeGet {
				return true
			}
		}
	}

	return false
}
