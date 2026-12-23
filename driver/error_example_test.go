package driver_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/driver/tcs"
	gsTesting "github.com/tarantool/go-storage/v2/internal/testing"
	"github.com/tarantool/go-storage/v2/operation"
)

// Example_errorKinds shows how to tell apart the errors of any storage. Here it
// is a Tarantool config storage where the account has no rights.
func Example_errorKinds() {
	refusal := tarantool.ServerError{
		Code:         iproto.ER_ACCESS_DENIED,
		Msg:          "Execute access to function 'config.storage.txn' is denied for user 'reader'",
		ExtendedInfo: nil,
	}
	client := gsTesting.NewMockDoerWithWatcher(gsTesting.NewMockDoer(gsTesting.NewT(), refusal), nil)
	stor := storage.NewStorage(tcs.New(client))

	_, err := stor.Tx(context.Background()).
		Then(operation.Put([]byte("/key"), []byte("value"))).
		Commit()

	switch {
	case err == nil:
		fmt.Println("Stored.")
	case errors.Is(err, driver.ErrPermissionDenied), errors.Is(err, driver.ErrUnauthenticated):
		fmt.Println("Check the account: nothing was stored.")
	case errors.Is(err, driver.ErrNotLeader):
		fmt.Println("Try again: nothing was stored.")
	case errors.Is(err, driver.ErrOutcomeUnknown):
		fmt.Println("Read the key first: it may be stored.")
	default:
		fmt.Println("It has failed:", err)
	}

	// The native error is there as well.
	var native tarantool.ServerError
	if errors.As(err, &native) {
		fmt.Println(native.Msg)
	}

	// Output:
	// Check the account: nothing was stored.
	// Execute access to function 'config.storage.txn' is denied for user 'reader'
}
