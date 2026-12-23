package tcs_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-storage/v2/locker"
)

// The tests of this file run in virtual time: a test that waits for longer than
// it should fails at once, and a goroutine that is left behind fails it too.

// fakeTTL is the TTL of the locks here. A third of it is no whole number of
// seconds, so a renewal is not at the same moment as something else by chance.
const fakeTTL = 10 * time.Second

func isDone(lock locker.Locker) bool {
	select {
	case <-lock.Done():
		return true
	default:
		return false
	}
}

// eachAcquire runs the test in a bubble of its own for Lock and for TryLock.
func eachAcquire(t *testing.T, test func(t *testing.T, acquire func(locker.Locker, context.Context) error)) {
	t.Helper()

	for name, acquire := range map[string]func(locker.Locker, context.Context) error{
		"Lock":    locker.Locker.Lock,
		"TryLock": locker.Locker.TryLock,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				t.Helper()
				test(t, acquire)
			})
		})
	}
}

func TestLocker_Loss_KeyIsGone(t *testing.T) {
	t.Parallel()

	eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
		t.Helper()

		server := newFakeServer()
		lock := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, acquire(lock, t.Context()))

		time.Sleep(2 * fakeTTL)
		require.False(t, isDone(lock))

		start := time.Now()

		server.remove(lock.Key())
		<-lock.Done()
		assert.LessOrEqual(t, time.Since(start), fakeTTL/3, "the next renewal must notice that the key is gone")

		require.NoError(t, lock.Unlock(t.Context()))
	})
}

func TestLocker_Loss_CutOff(t *testing.T) {
	t.Parallel()

	modes := map[string]linkMode{"held": linkHeld, "down": linkDown}

	for name, mode := range modes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
				t.Helper()

				server := newFakeServer()
				link := server.connect()
				lock := newFakeLocker(t.Context(), t, link, fakeTTL)
				require.NoError(t, acquire(lock, t.Context()))

				link.set(mode)

				// Another one waits for the lock over a link of its own.
				other := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
				require.NoError(t, other.Lock(t.Context()))
				assert.True(t, isDone(lock), "the holder must be told before another one has the lock")

				// The holder does not come back to the lock with the link.
				link.set(linkUp)
				time.Sleep(2 * fakeTTL)
				assert.True(t, isDone(lock))
				assert.False(t, isDone(other))
				assert.Equal(t, []string{other.Key()}, server.keys())

				require.NoError(t, lock.Unlock(t.Context()))
				require.False(t, isDone(other), "the late Unlock must not release the lock of another one")
				require.NoError(t, other.Unlock(t.Context()))
			})
		})
	}
}

// The server counts the TTL from the moment it writes the key, and the answer
// may come much later.
func TestLocker_Loss_CountsFromBeforeRequest(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		link := server.connect()
		lock := newFakeLocker(t.Context(), t, link, fakeTTL)
		start := time.Now()

		// The key is there at once, Lock returns four seconds later, and no
		// renewal gets through.
		link.set(linkDown, "keepalive")
		link.set(linkHeld, "get")
		time.AfterFunc(4*time.Second, func() { link.set(linkUp, "get") })
		require.NoError(t, lock.Lock(t.Context()))
		assert.Equal(t, 4*time.Second, time.Since(start))

		<-lock.Done()
		assert.Less(t, time.Since(start), fakeTTL)
		assert.Greater(t, time.Since(start), fakeTTL*9/10, "the lock must not be given up much earlier")

		require.NoError(t, lock.Unlock(t.Context()))
	})
}

func TestLocker_Renewal_IsTriedAgain(t *testing.T) {
	t.Parallel()

	modes := map[string]linkMode{"down": linkDown, "held": linkHeld, "no answer": linkMute}

	for name, mode := range modes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
				t.Helper()

				server := newFakeServer()
				link := server.connect()
				lock := newFakeLocker(t.Context(), t, link, fakeTTL)
				require.NoError(t, acquire(lock, t.Context()))

				key := lock.Key()

				// The connection breaks for a part of the TTL, again and again
				// and each time at another moment between two renewals.
				for range 100 {
					link.set(mode)
					time.Sleep(fakeTTL * 2 / 5)
					link.set(linkUp)
					time.Sleep(fakeTTL * 3 / 4)
					require.False(t, isDone(lock))
				}

				assert.Equal(t, []string{key}, server.keys())
				require.NoError(t, lock.Unlock(t.Context()))
			})
		})
	}
}

// The smallest TTL is one second. It leaves time for more than one renewal too.
func TestLocker_Renewal_SmallestTTL(t *testing.T) {
	t.Parallel()

	for _, ttl := range []time.Duration{0, time.Second, 1900 * time.Millisecond} {
		t.Run(ttl.String(), func(t *testing.T) {
			t.Parallel()

			eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
				t.Helper()

				server := newFakeServer()
				link := server.connect()
				lock := newFakeLocker(t.Context(), t, link, ttl)
				require.NoError(t, acquire(lock, t.Context()))

				key := lock.Key()

				for range 100 {
					link.set(linkDown)
					time.Sleep(400 * time.Millisecond)
					link.set(linkUp)
					time.Sleep(750 * time.Millisecond)
					require.False(t, isDone(lock))
				}

				assert.Equal(t, []string{key}, server.keys())

				require.NoError(t, lock.Unlock(t.Context()))
			})
		})
	}
}

func TestLocker_Loss_LifetimeContext(t *testing.T) {
	t.Parallel()

	eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
		t.Helper()

		server := newFakeServer()
		lifetime, cancel := context.WithCancel(t.Context())
		lock := newFakeLocker(lifetime, t, server.connect(), fakeTTL)
		require.NoError(t, acquire(lock, t.Context()))

		start := time.Now()

		cancel()
		<-lock.Done()
		assert.Zero(t, time.Since(start), "Done must be closed with the lifetime context")

		// The key is not renewed anymore, and Unlock removes it before its end.
		require.Len(t, server.keys(), 1)
		require.NoError(t, lock.Unlock(t.Context()))
		assert.Empty(t, server.keys())

		require.ErrorIs(t, acquire(lock, t.Context()), context.Canceled, "the locker is over")
		assert.Empty(t, server.keys())
	})
}

func TestLocker_Loss_ServerClockJumps(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		lock := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, lock.Lock(t.Context()))

		start := time.Now()

		server.jump(time.Hour)
		<-lock.Done()
		assert.LessOrEqual(t, time.Since(start), fakeTTL/3)

		require.NoError(t, lock.Unlock(t.Context()))
	})
}

func TestLocker_Loss_LockAgain(t *testing.T) {
	t.Parallel()

	eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
		t.Helper()

		server := newFakeServer()
		link := server.connect()
		lock := newFakeLocker(t.Context(), t, link, fakeTTL)
		require.NoError(t, acquire(lock, t.Context()))

		lost := lock.Key()

		// The server renews the key, and the holder does not know: it stops
		// earlier than the key ends.
		link.set(linkMute, "keepalive")
		<-lock.Done()
		require.Equal(t, []string{lost}, server.keys())
		link.set(linkUp)

		require.NoError(t, acquire(lock, t.Context()), "the key that was lost must not be in the way")
		assert.False(t, isDone(lock))
		assert.NotEqual(t, lost, lock.Key())
		assert.Equal(t, []string{lock.Key()}, server.keys())

		require.NoError(t, lock.Unlock(t.Context()))
	})
}

func TestLocker_Unlock_RenewalInFlight(t *testing.T) {
	t.Parallel()

	eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
		t.Helper()

		server := newFakeServer()
		link := server.connect()
		lock := newFakeLocker(t.Context(), t, link, fakeTTL)
		require.NoError(t, acquire(lock, t.Context()))

		link.set(linkHeld, "keepalive")
		time.Sleep(fakeTTL/3 + time.Second)
		require.Equal(t, 1, link.count("keepalive"))

		done := lock.Done()

		require.NoError(t, lock.Unlock(t.Context()))
		<-done
		assert.Empty(t, server.keys())

		// The renewal reaches the server after the deletion.
		link.set(linkUp, "keepalive")
		time.Sleep(fakeTTL)
		assert.Empty(t, server.keys())
		assert.Equal(t, 1, link.count("keepalive"), "nothing must be renewed after Unlock")
	})
}

func TestLocker_Wait_OwnKeyIsGone(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		holder := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, holder.Lock(t.Context()))

		waiter := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		result := make(chan error, 1)

		go func() { result <- waiter.Lock(t.Context()) }()

		synctest.Wait()

		for _, key := range server.keys() {
			if key != holder.Key() {
				server.remove(key)
			}
		}

		require.ErrorIs(t, <-result, locker.ErrSessionExpired)
		assert.Zero(t, server.watching())
		assert.True(t, isDone(waiter))
		require.ErrorIs(t, waiter.Unlock(t.Context()), locker.ErrLockReleased)
		require.NoError(t, holder.Unlock(t.Context()))
	})
}

// The holder goes at the same moment as the key of the one who waits: an empty
// queue must not be taken for the lock.
func TestLocker_Wait_QueueIsEmpty(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		holder := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, holder.Lock(t.Context()))

		waiter := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		result := make(chan error, 1)

		go func() { result <- waiter.Lock(t.Context()) }()

		synctest.Wait()

		server.remove(server.keys()...)

		require.ErrorIs(t, <-result, locker.ErrSessionExpired)
		assert.True(t, isDone(waiter))
		require.NoError(t, holder.Unlock(t.Context()))
	})
}

func TestLocker_Wait_CutOff(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		holder := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, holder.Lock(t.Context()))

		link := server.connect()
		waiter := newFakeLocker(t.Context(), t, link, fakeTTL)
		result := make(chan error, 1)

		go func() { result <- waiter.Lock(t.Context()) }()

		time.Sleep(2 * fakeTTL)
		link.set(linkHeld)

		start := time.Now()

		require.ErrorIs(t, <-result, locker.ErrSessionExpired)
		assert.Less(t, time.Since(start), 2*fakeTTL)
		assert.Zero(t, server.watching())
		require.NoError(t, holder.Unlock(t.Context()))
	})
}

// A new watcher is notified at once, which is no reason to make another one.
func TestLocker_Wait_DoesNotPoll(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		server := newFakeServer()
		first := newFakeLocker(t.Context(), t, server.connect(), fakeTTL)
		require.NoError(t, first.Lock(t.Context()))

		links := []*fakeLink{server.connect(), server.connect()}
		waiters := make([]locker.Locker, 0, len(links))
		results := make(chan locker.Locker, len(links))

		for _, link := range links {
			waiter := newFakeLocker(t.Context(), t, link, fakeTTL)

			waiters = append(waiters, waiter)

			go func() {
				if waiter.Lock(t.Context()) == nil {
					results <- waiter
				}
			}()

			synctest.Wait()
		}

		time.Sleep(10 * fakeTTL)

		for _, link := range links {
			assert.Equal(t, 2, link.count("get"))
		}

		assert.Equal(t, len(links), server.watching())
		assert.Empty(t, results)

		// They get the lock in the order in which they came.
		require.NoError(t, first.Unlock(t.Context()))

		for _, waiter := range waiters {
			require.Same(t, waiter, <-results)
			require.NoError(t, waiter.Unlock(t.Context()))
		}

		assert.Zero(t, server.watching())
		assert.Empty(t, server.keys())
	})
}

func TestLocker_Acquire_AnswerIsLost(t *testing.T) {
	t.Parallel()

	eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
		t.Helper()

		server := newFakeServer()
		link := server.connect()
		lock := newFakeLocker(t.Context(), t, link, fakeTTL)

		link.set(linkMute, "put")

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, acquire(lock, ctx), context.DeadlineExceeded)
		assert.Empty(t, server.keys(), "the key must not be left in the queue")
		assert.True(t, isDone(lock))

		// Without an end of the context the attempt ends with the TTL.
		start := time.Now()

		require.ErrorIs(t, acquire(lock, t.Context()), locker.ErrSessionExpired)
		assert.LessOrEqual(t, time.Since(start), fakeTTL)
	})
}

func TestLocker_Acquire_CanceledWithoutServer(t *testing.T) {
	t.Parallel()

	eachAcquire(t, func(t *testing.T, acquire func(locker.Locker, context.Context) error) {
		t.Helper()

		server := newFakeServer()
		link := server.connect()
		lock := newFakeLocker(t.Context(), t, link, time.Minute)

		link.set(linkHeld, "get", "delete")

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		start := time.Now()

		require.ErrorIs(t, acquire(lock, ctx), context.DeadlineExceeded)
		assert.LessOrEqual(t, time.Since(start), 10*time.Second)

		// Let the server carry out what was held back.
		link.set(linkUp, "get", "delete")
		assert.Empty(t, server.keys())
	})
}
