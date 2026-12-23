package integrity_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/integrity"
	"github.com/tarantool/go-storage/v2/internal/mocks"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
	"github.com/tarantool/go-storage/v2/tx"
)

// TestStore_ErrorKinds checks that the kind of an error of a driver is not lost
// on its way up through all the layers.
func TestStore_ErrorKinds(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for _, kind := range []error{
		driver.ErrPermissionDenied,
		driver.ErrUnauthenticated,
		driver.ErrNotLeader,
		driver.ErrTooLarge,
		driver.ErrOutcomeUnknown,
	} {
		t.Run(kind.Error(), func(t *testing.T) {
			t.Parallel()

			errDriver := fmt.Errorf("transaction failed: %w", kind)

			drv := mocks.NewDriverMock(t)
			drv.ExecuteMock.Set(func(context.Context, []predicate.Predicate,
				[]operation.Operation, []operation.Operation,
			) (tx.Response, error) {
				return tx.Response{}, errDriver
			})
			drv.NewLockerMock.Set(func(context.Context, string, ...locker.Option) (locker.Locker, error) {
				return nil, errDriver
			})

			stor, err := storage.Prefixed("/prefix", storage.NewStorage(drv))
			require.NoError(t, err)

			codec, err := integrity.NewCodecBuilder[string]().WithObjectLocation("objects").Build()
			require.NoError(t, err)

			store := codec.Bind(stor)

			require.ErrorIs(t, store.Put(ctx, "name", "value"), kind)
			require.ErrorIs(t, store.Delete(ctx, "name"), kind)

			_, err = store.Get(ctx, "name")
			require.ErrorIs(t, err, kind)

			_, err = store.Range(ctx, "")
			require.ErrorIs(t, err, kind)

			_, err = stor.Range(ctx, storage.WithPrefix("/"))
			require.ErrorIs(t, err, kind)

			_, err = stor.NewLocker(ctx, "/lock")
			require.ErrorIs(t, err, kind)
		})
	}
}
