//nolint:paralleltest // see integration_test.go for the package-level rationale.
package etcd_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	etcdclient "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	etcddriver "github.com/tarantool/go-storage/v2/driver/etcd"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
)

// putIf writes a key if the predicate is true and reports whether it was.
func putIf(ctx context.Context, t *testing.T, driver *etcddriver.Driver, pred predicate.Predicate) bool {
	t.Helper()

	resp, err := driver.Execute(ctx, []predicate.Predicate{pred}, []operation.Operation{
		operation.Put([]byte("/fenced/"+t.Name()), []byte("value")),
	}, nil)
	require.NoError(t, err)

	return resp.Succeeded
}

// waitQueue waits until the queue of the lock has the number of keys.
func waitQueue(ctx context.Context, t *testing.T, client *etcdclient.Client, name string, size int64) {
	t.Helper()

	require.Eventually(t, func() bool {
		resp, err := client.Get(ctx, name+"/", etcdclient.WithPrefix(), etcdclient.WithCountOnly())

		return err == nil && resp.Count == size
	}, lockerTestTimeout, 5*time.Millisecond)
}

// newPlainMutex returns what the locker was before it had a value, and what it
// is without one.
func newPlainMutex(ctx context.Context, t *testing.T, client *etcdclient.Client, name string) *concurrency.Mutex {
	t.Helper()

	session, err := concurrency.NewSession(client, concurrency.WithContext(ctx))
	require.NoError(t, err)

	return concurrency.NewMutex(session, name)
}

func TestLocker_ReadHolder(t *testing.T) {
	driver, client := createTestDriverConcrete(t)

	ctx, cancel := context.WithTimeout(t.Context(), lockerTestTimeout)
	t.Cleanup(cancel)

	name := testLockName(t)

	_, _, err := driver.ReadHolder(ctx, "no-slash")
	require.ErrorIs(t, err, locker.ErrNameNoLeadingSlash)

	_, held, err := driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.False(t, held)

	first, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host-1")))
	require.NoError(t, err)
	require.NoError(t, first.Lock(ctx))

	second, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host-2")))
	require.NoError(t, err)
	require.ErrorIs(t, second.TryLock(ctx), locker.ErrLocked)

	acquired := make(chan error, 1)

	go func() { acquired <- second.Lock(ctx) }()

	waitQueue(ctx, t, client, name, 2)

	// The one who waits is no holder. A driver without locks can tell it too.
	for _, reader := range []*etcddriver.Driver{driver, etcddriver.New(client)} {
		holder, held, err := reader.ReadHolder(ctx, name)
		require.NoError(t, err)
		assert.True(t, held)
		assert.Equal(t, locker.Holder{Key: first.Key(), Value: []byte("host-1")}, holder)
	}

	require.NoError(t, first.Unlock(ctx))
	require.NoError(t, <-acquired)

	holder, held, err := driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, locker.Holder{Key: second.Key(), Value: []byte("host-2")}, holder)

	require.NoError(t, second.Unlock(ctx))

	_, held, err = driver.ReadHolder(ctx, name)
	require.NoError(t, err)
	assert.False(t, held)
}

// TestLocker_WithValue_KeyLayout compares the key with that of the mutex.
func TestLocker_WithValue_KeyLayout(t *testing.T) {
	driver, client := createTestDriverConcrete(t)

	ctx, cancel := context.WithTimeout(t.Context(), lockerTestTimeout)
	t.Cleanup(cancel)

	name := testLockName(t)

	lock, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host-1")))
	require.NoError(t, err)
	require.NoError(t, lock.Lock(ctx))

	resp, err := client.Get(ctx, name+"/", etcdclient.WithPrefix())
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)

	assert.NotZero(t, resp.Kvs[0].Lease)
	assert.Equal(t, fmt.Sprintf("%s/%x", name, resp.Kvs[0].Lease), string(resp.Kvs[0].Key))
	assert.Equal(t, lock.Key(), string(resp.Kvs[0].Key))
	assert.Equal(t, int64(1), resp.Kvs[0].Version, "the key is written once")
	assert.Equal(t, "host-1", string(resp.Kvs[0].Value))

	require.NoError(t, lock.Unlock(ctx))
}

// TestLocker_WithValue_MeetsPlainMutex takes one lock by the present version of
// the library with a value, and by the former one, which was the plain mutex.
func TestLocker_WithValue_MeetsPlainMutex(t *testing.T) {
	driver, client := createTestDriverConcrete(t)

	ctx, cancel := context.WithTimeout(t.Context(), lockerTestTimeout)
	t.Cleanup(cancel)

	t.Run("the plain mutex waits for the value", func(t *testing.T) {
		name := testLockName(t)
		plain := newPlainMutex(ctx, t, client, name)

		lock, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host-1")))
		require.NoError(t, err)
		require.NoError(t, lock.Lock(ctx))
		require.ErrorIs(t, plain.TryLock(ctx), concurrency.ErrLocked)

		acquired := make(chan error, 1)

		go func() { acquired <- plain.Lock(ctx) }()

		waitQueue(ctx, t, client, name, 2)

		select {
		case err := <-acquired:
			t.Fatalf("The plain mutex got a lock that is held (err=%v)", err)
		default:
		}

		require.NoError(t, lock.Unlock(ctx))
		require.NoError(t, <-acquired)

		holder, held, err := driver.ReadHolder(ctx, name)
		require.NoError(t, err)
		assert.True(t, held)
		assert.Equal(t, plain.Key(), holder.Key)
		assert.Empty(t, holder.Value)

		require.NoError(t, plain.Unlock(ctx))
	})

	t.Run("the value waits for the plain mutex", func(t *testing.T) {
		name := testLockName(t)
		plain := newPlainMutex(ctx, t, client, name)

		require.NoError(t, plain.Lock(ctx))

		lock, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host-1")))
		require.NoError(t, err)
		require.ErrorIs(t, lock.TryLock(ctx), locker.ErrLocked)

		acquired := make(chan error, 1)

		go func() { acquired <- lock.Lock(ctx) }()

		waitQueue(ctx, t, client, name, 2)

		select {
		case err := <-acquired:
			t.Fatalf("The locker got a lock that is held (err=%v)", err)
		default:
		}

		require.NoError(t, plain.Unlock(ctx))
		require.NoError(t, <-acquired)
		require.NoError(t, lock.Unlock(ctx))
	})

	t.Run("one holder at a time", func(t *testing.T) {
		const contenders = 12

		name := testLockName(t)
		results := make(chan error, contenders)

		var holders atomic.Int64

		section := func() error {
			defer holders.Add(-1)

			if holders.Add(1) != 1 {
				return errors.New("two holders at a time")
			}

			_, err := client.Get(ctx, name)
			if err != nil {
				return fmt.Errorf("work under the lock: %w", err)
			}

			return nil
		}

		contend := func(lock, unlock func(context.Context) error) {
			err := lock(ctx)
			if err == nil {
				err = errors.Join(section(), unlock(ctx))
			}

			results <- err
		}

		for range contenders / 2 {
			plain := newPlainMutex(ctx, t, client, name)

			lock, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host")))
			require.NoError(t, err)

			go contend(plain.Lock, plain.Unlock)
			go contend(lock.Lock, lock.Unlock)
		}

		for range contenders {
			require.NoError(t, <-results)
		}
	})
}

func TestLocker_WithValue_FailedLockLeavesNoKey(t *testing.T) {
	driver, client := createTestDriverConcrete(t)

	ctx, cancel := context.WithTimeout(t.Context(), lockerTestTimeout)
	t.Cleanup(cancel)

	name := testLockName(t)

	holder, err := driver.NewLocker(ctx, name)
	require.NoError(t, err)
	require.NoError(t, holder.Lock(ctx))

	lock, err := driver.NewLocker(ctx, name, locker.WithValue([]byte("host-1")))
	require.NoError(t, err)

	// The context ends as soon as the key is there: a request of the mutex may
	// be on the way then, or the mutex waits already.
	for range 20 {
		waitCtx, stop := context.WithCancel(ctx)
		failed := make(chan error, 1)

		go func() { failed <- lock.Lock(waitCtx) }()

		waitQueue(ctx, t, client, name, 2)
		stop()
		require.ErrorIs(t, <-failed, context.Canceled)
		waitQueue(ctx, t, client, name, 1)
	}

	// The mutex fails, and its request reaches the server after that.
	errMutex := errors.New("no answer")
	callCtx, stop := context.WithCancel(ctx)

	var own etcdclient.LeaseID

	err = etcddriver.LockBy(callCtx, lock, func(context.Context) error {
		defer stop()

		resp, err := client.Get(ctx, name+"/", etcdclient.WithLastCreate()...)
		if err != nil {
			return fmt.Errorf("find the key: %w", err)
		}

		own = etcdclient.LeaseID(resp.Kvs[0].Lease)

		return errMutex
	})
	require.ErrorIs(t, err, errMutex)

	_, err = client.Put(ctx, fmt.Sprintf("%s/%x", name, own), "", etcdclient.WithLease(own))
	require.ErrorIs(t, err, rpctypes.ErrLeaseNotFound)
	waitQueue(ctx, t, client, name, 1)

	// The locker is good for another attempt.
	require.NoError(t, holder.Unlock(ctx))
	require.NoError(t, lock.Lock(ctx))
	require.NoError(t, lock.Unlock(ctx))
}

func TestLocker_Fence(t *testing.T) {
	driver, client := createTestDriverConcrete(t)

	ctx, cancel := context.WithTimeout(t.Context(), lockerTestTimeout)
	t.Cleanup(cancel)

	for _, opts := range [][]locker.Option{nil, {locker.WithValue([]byte("host-1"))}} {
		name := testLockName(t)

		lifetime, end := context.WithCancel(ctx)
		defer end()

		first, err := driver.NewLocker(lifetime, name, opts...)
		require.NoError(t, err)

		_, err = locker.Fence(first)
		require.ErrorIs(t, err, locker.ErrLockReleased)

		require.NoError(t, first.Lock(ctx))

		stale, err := locker.Fence(first)
		require.NoError(t, err)
		assert.True(t, putIf(ctx, t, driver, stale))

		// The key goes, another one gets the lock, and the first does not know.
		_, err = client.Delete(ctx, first.Key())
		require.NoError(t, err)
		assert.False(t, putIf(ctx, t, driver, stale), "nobody holds the lock")

		second, err := driver.NewLocker(ctx, name, opts...)
		require.NoError(t, err)
		require.NoError(t, second.Lock(ctx))

		fence, err := locker.Fence(second)
		require.NoError(t, err)
		assert.False(t, putIf(ctx, t, driver, stale))
		assert.True(t, putIf(ctx, t, driver, fence))

		// The first one is told of the loss.
		end()
		<-first.Done()

		_, err = locker.Fence(first)
		require.ErrorIs(t, err, locker.ErrSessionExpired)

		require.NoError(t, second.Unlock(ctx))
		assert.False(t, putIf(ctx, t, driver, fence))

		_, err = locker.Fence(second)
		require.ErrorIs(t, err, locker.ErrLockReleased)
	}
}
