package tcs_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2/driver/tcs"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
)

// putIf writes a key if the predicate is true and reports whether it was.
func putIf(ctx context.Context, t *testing.T, driver *tcs.Driver, pred predicate.Predicate) bool {
	t.Helper()

	resp, err := driver.Execute(ctx, []predicate.Predicate{pred}, []operation.Operation{
		operation.Put([]byte("/fenced/"+t.Name()), []byte("value")),
	}, nil)
	require.NoError(t, err)

	return resp.Succeeded
}

func TestLocker_ReadHolder(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "holder")

	_, _, err := driver.ReadHolder(ctx, "no-slash")
	require.ErrorIs(t, err, locker.ErrNameNoLeadingSlash)

	_, held, err := driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.False(t, held)

	first, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL), locker.WithValue([]byte("host-1")))
	require.NoError(t, err)
	require.NoError(t, first.Lock(ctx))

	second, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL), locker.WithValue([]byte("host-2")))
	require.NoError(t, err)

	acquired := make(chan error, 1)

	go func() { acquired <- second.Lock(ctx) }()

	// Wait until the second one is in the queue: it is no holder yet.
	require.Eventually(t, func() bool {
		resp, err := driver.Execute(ctx, nil, []operation.Operation{operation.Get([]byte(name + "/"))}, nil)

		return err == nil && len(resp.Results[0].Values) == 2
	}, lockerTestTTL, 5*time.Millisecond)

	holder, held, err := driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, locker.Holder{Key: first.Key(), Value: []byte("host-1")}, holder)

	require.NoError(t, first.Unlock(ctx))
	require.NoError(t, <-acquired)

	holder, held, err = driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, locker.Holder{Key: second.Key(), Value: []byte("host-2")}, holder)

	require.NoError(t, second.Unlock(ctx))

	_, held, err = driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.False(t, held)
}

// TestLocker_WithValue_MeetsFormerVersion takes one lock by the present version
// of the library and by the calls of the former one, which wrote no value.
func TestLocker_WithValue_MeetsFormerVersion(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	conn := newTestProxy(t, tcsEndpoints[0]).connect(ctx, t)
	name := testLockerKey(t, "former")
	former := name + "/b7c1f1c6-3f0e-4f0a-9d53-6f6f0f6f2a11"

	call := func(function string, args ...any) []any {
		result, err := conn.Do(tarantool.NewCallRequest(function).Args(args).Context(ctx)).Get()
		require.NoError(t, err)

		return result
	}

	call("config.storage.put", former, "", map[string]any{"ttl": 60})

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL), locker.WithValue([]byte("host-1")))
	require.NoError(t, err)
	require.ErrorIs(t, lock.TryLock(ctx), locker.ErrLocked)

	holder, held, err := driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, former, holder.Key)
	assert.Empty(t, holder.Value)

	call("config.storage.delete", former)
	require.NoError(t, lock.TryLock(ctx))

	// The former version lists the queue and compares the revisions.
	call("config.storage.put", former, "", map[string]any{"ttl": 60})

	resp, err := driver.Execute(ctx, nil, []operation.Operation{operation.Get([]byte(name + "/"))}, nil)
	require.NoError(t, err)
	require.Len(t, resp.Results[0].Values, 2)

	revisions := map[string]int64{}
	for _, found := range resp.Results[0].Values {
		revisions[string(found.Key)] = found.ModRevision
	}

	assert.Less(t, revisions[lock.Key()], revisions[former])

	call("config.storage.delete", former)
	require.NoError(t, lock.Unlock(ctx))
}

func TestLocker_Fence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "fence")

	first, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	_, err = locker.Fence(first)
	require.ErrorIs(t, err, locker.ErrLockReleased)

	require.NoError(t, first.Lock(ctx))

	stale, err := locker.Fence(first)
	require.NoError(t, err)
	assert.True(t, putIf(ctx, t, driver, stale))

	// The key goes, and another one gets the lock before the first one knows.
	cleanupTestKey(ctx, driver, []byte(first.Key()))
	assert.False(t, putIf(ctx, t, driver, stale), "nobody holds the lock")

	second, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)
	require.NoError(t, second.Lock(ctx))

	fence, err := locker.Fence(second)
	require.NoError(t, err)
	assert.False(t, putIf(ctx, t, driver, stale))
	assert.True(t, putIf(ctx, t, driver, fence))

	<-first.Done()

	_, err = locker.Fence(first)
	require.ErrorIs(t, err, locker.ErrSessionExpired)
	require.NoError(t, first.Unlock(ctx))
	assert.True(t, putIf(ctx, t, driver, fence))

	require.NoError(t, second.Unlock(ctx))
	assert.False(t, putIf(ctx, t, driver, fence))

	_, err = locker.Fence(second)
	require.ErrorIs(t, err, locker.ErrLockReleased)
}

// One fence is good for the whole time of the lock, whatever the renewals do.
func TestLocker_Fence_OutlivesRenewals(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	lock, err := driver.NewLocker(ctx, testLockerKey(t, "renewals"), locker.WithTTL(time.Second))
	require.NoError(t, err)
	require.NoError(t, lock.Lock(ctx))

	fence, err := locker.Fence(lock)
	require.NoError(t, err)

	for start := time.Now(); time.Since(start) < 2*time.Second; {
		require.True(t, putIf(ctx, t, driver, fence))
	}

	require.NoError(t, lock.Unlock(ctx))
}

// A key that waits in the queue gives no fence.
func TestLocker_Fence_NotWhileWaiting(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		holder := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, holder.Lock(t.Context()))

		waiter := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		acquired := make(chan error, 1)

		go func() { acquired <- waiter.Lock(t.Context()) }()

		synctest.Wait()
		require.Len(t, server.keys(), 2)

		_, err := locker.Fence(waiter)
		require.ErrorIs(t, err, locker.ErrLockReleased)

		require.NoError(t, holder.Unlock(t.Context()))
		require.NoError(t, <-acquired)

		fence, err := locker.Fence(waiter)
		require.NoError(t, err)
		assert.Equal(t, waiter.Key(), string(fence.Key()))
		require.NoError(t, waiter.Unlock(t.Context()))
	})
}
