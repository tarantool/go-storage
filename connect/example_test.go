package connect_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tarantool/go-storage/v2/connect"
	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/operation"
)

// ExampleNewTCSStorage_leaderWait writes to a config storage of three instances
// that may change its leader at any time.
//
//nolint:testableexamples // It needs a storage to run.
func ExampleNewTCSStorage_leaderWait() {
	ctx := context.Background()

	stor, cleanup, err := connect.NewTCSStorage(ctx, connect.Config{ //nolint:exhaustruct
		Endpoints:  []string{"tcs-1:3301", "tcs-2:3301", "tcs-3:3301"},
		Username:   "client",
		Password:   "secret",
		LeaderWait: 15 * time.Second,
	})
	if err != nil {
		fmt.Println("There is no leader to connect to:", err)
		return
	}

	defer cleanup()

	_, err = stor.Tx(ctx).
		Then(operation.Put([]byte("/key"), []byte("value"))).
		Commit()

	switch {
	case err == nil:
		fmt.Println("Stored.")
	case errors.Is(err, driver.ErrNotLeader):
		fmt.Println("No leader in 15 seconds. Nothing was stored.")
	case errors.Is(err, driver.ErrOutcomeUnknown):
		fmt.Println("The leader was lost in the middle. Read the key to know.")
	default:
		fmt.Println("It has failed:", err)
	}
}
