package etcd_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/operation"
)

// The kinds that need an etcd of their own are checked in the connect package.

func TestEtcdDriver_ErrorKinds_TooLarge(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	drv, done := createTestDriver(t)
	defer done()

	key := string(testKey(t, "key"))
	put := func(count, size int) error {
		ops := make([]operation.Operation, 0, count)
		for idx := range count {
			ops = append(ops, operation.Put(fmt.Appendf(nil, "%s-%d", key, idx), []byte(strings.Repeat("x", size))))
		}

		_, err := drv.Execute(ctx, nil, ops, nil)

		return err
	}

	// Etcd refuses it.
	err := put(1, 3<<19)
	require.ErrorIs(t, err, driver.ErrTooLarge)
	require.ErrorIs(t, err, rpctypes.ErrRequestTooLarge)

	// The client does not even send it.
	err = put(1, 3<<20)
	require.ErrorIs(t, err, driver.ErrTooLarge)
	require.NotErrorIs(t, err, driver.ErrOutcomeUnknown)

	err = put(129, 1)
	require.ErrorIs(t, err, driver.ErrTooLarge)
	require.ErrorIs(t, err, rpctypes.ErrTooManyOps)
}

func TestEtcdDriver_ErrorKinds_ContextEnded(t *testing.T) {
	t.Parallel()

	drv, done := createTestDriver(t)
	defer done()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := drv.Execute(ctx, nil, []operation.Operation{
		operation.Put(testKey(t, "key"), []byte("value")),
	}, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, driver.ErrOutcomeUnknown, "nothing was sent")
}
