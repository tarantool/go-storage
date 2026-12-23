package dummy_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-storage/v2/driver/dummy"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
)

// putIf writes a key if the predicate is true and reports whether it was.
func putIf(ctx context.Context, t *testing.T, driver *dummy.Driver, pred predicate.Predicate) bool {
	t.Helper()

	resp, err := driver.Execute(ctx, []predicate.Predicate{pred}, []operation.Operation{
		operation.Put([]byte("/fenced"), []byte("value")),
	}, nil)
	require.NoError(t, err)

	return resp.Succeeded
}

func TestDummyLocker_ReadHolder(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	driver := dummy.New()

	_, _, err := driver.ReadHolder(ctx, "no-slash")
	require.ErrorIs(t, err, locker.ErrNameNoLeadingSlash)

	_, held, err := driver.ReadHolder(ctx, "/holder")
	require.NoError(t, err)
	assert.False(t, held)

	lock, err := driver.NewLocker(ctx, "/holder", locker.WithValue([]byte("host-1")))
	require.NoError(t, err)
	require.NoError(t, lock.Lock(ctx))

	other, err := driver.NewLocker(ctx, "/holder", locker.WithValue([]byte("host-2")))
	require.NoError(t, err)
	require.ErrorIs(t, other.TryLock(ctx), locker.ErrLocked)

	holder, held, err := driver.ReadHolder(ctx, "/holder")
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, locker.Holder{Key: lock.Key(), Value: []byte("host-1")}, holder)

	require.NoError(t, lock.Unlock(ctx))

	_, held, err = driver.ReadHolder(ctx, "/holder")
	require.NoError(t, err)
	assert.False(t, held)
}

func TestDummyLocker_Fence(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	driver := dummy.New()

	lock, err := driver.NewLocker(ctx, "/fence")
	require.NoError(t, err)

	_, err = locker.Fence(lock)
	require.ErrorIs(t, err, locker.ErrLockReleased)

	require.NoError(t, lock.TryLock(ctx))

	first, err := locker.Fence(lock)
	require.NoError(t, err)
	assert.True(t, putIf(ctx, t, driver, first))
	assert.True(t, putIf(ctx, t, driver, first), "the fence holds for more than one write")

	require.NoError(t, lock.Unlock(ctx))
	assert.False(t, putIf(ctx, t, driver, first))

	_, err = locker.Fence(lock)
	require.ErrorIs(t, err, locker.ErrLockReleased)

	// The next acquisition, of the same Locker too, has another fence.
	require.NoError(t, lock.Lock(ctx))

	second, err := locker.Fence(lock)
	require.NoError(t, err)
	assert.False(t, putIf(ctx, t, driver, first))
	assert.True(t, putIf(ctx, t, driver, second))
	require.NoError(t, lock.Unlock(ctx))

	// The locks are no keys of the storage.
	resp, err := driver.Execute(ctx, nil, []operation.Operation{operation.Get([]byte("/"))}, nil)
	require.NoError(t, err)
	require.Len(t, resp.Results[0].Values, 1)
	assert.Equal(t, "/fenced", string(resp.Results[0].Values[0].Key))
}
