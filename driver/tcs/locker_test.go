package tcs_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2/driver/tcs"
	"github.com/tarantool/go-storage/v2/locker"
)

const lockerTestTTL = 3 * time.Second

// lockerTestSlack is extra time beyond lockerTestTTL for a key to expire.
const lockerTestSlack = 4 * time.Second

func testLockerKey(t *testing.T, suffix string) string {
	t.Helper()
	return fmt.Sprintf("/locker-test/%s/%s", t.Name(), suffix)
}

// createTestLockerDriver builds a TCS driver and skips the test when the
// server does not advertise ttl+keepalive.
func createTestLockerDriver(ctx context.Context, t *testing.T) (*tcs.Driver, func()) {
	t.Helper()

	driver, done := createTestDriver(ctx, t)

	// Probing features requires going through NewLocker — infoFeatures is
	// package-private.
	_, err := driver.NewLocker(ctx, "/probe", locker.WithTTL(lockerTestTTL))
	if errors.Is(err, tcs.ErrUnsupportedFeatures) {
		done()
		t.Skip("TCS instance does not support ttl+keepalive — skipping locker integration tests")
	}

	require.NoError(t, err)

	return driver, done
}

func TestLocker_NewLocker_InvalidName(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	t.Cleanup(done)

	cases := []struct {
		name string
		desc string
	}{
		{"no-leading-slash", "no leading slash"},
		{"/trailing/slash/", "trailing slash"},
		{"", "empty string"},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			t.Parallel()

			_, err := driver.NewLocker(ctx, tc.name, locker.WithTTL(lockerTestTTL))
			require.Error(t, err, "expected error for name %q", tc.name)
		})
	}
}

func TestLocker_AcquireRelease(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "basic")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.Lock(ctx))
	assert.NotEmpty(t, lock.Key(), "Key() must be non-empty after Lock")

	require.NoError(t, lock.Unlock(ctx))
	assert.Empty(t, lock.Key(), "Key() must be empty after Unlock")
}

func TestLocker_Unlock_NotHeld(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "not-held")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	err = lock.Unlock(ctx)
	require.ErrorIs(t, err, locker.ErrLockReleased)
}

func TestLocker_Lock_Idempotent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "idempotent")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.Lock(ctx))
	require.NoError(t, lock.Lock(ctx), "re-Lock on held locker must be a no-op")
	require.NoError(t, lock.Unlock(ctx))
}

func TestLocker_Contention(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "contention")

	lockerA, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lockerA.Lock(ctx))

	lockerB, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	bDone := make(chan error, 1)

	go func() {
		bDone <- lockerB.Lock(ctx)
	}()

	time.Sleep(500 * time.Millisecond)

	select {
	case err := <-bDone:
		t.Fatalf("B acquired lock before A released it (err=%v)", err)
	default:
	}

	require.NoError(t, lockerA.Unlock(ctx))

	select {
	case err := <-bDone:
		require.NoError(t, err, "B should acquire lock after A unlocks")
	case <-time.After(10 * time.Second):
		t.Fatal("B did not acquire lock within timeout after A released")
	}

	require.NoError(t, lockerB.Unlock(ctx))
}

func TestLocker_TryLock_Contended(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "try-lock")

	lockerA, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lockerA.Lock(ctx))

	lockerB, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	err = lockerB.TryLock(ctx)
	require.ErrorIs(t, err, locker.ErrLocked, "TryLock must return ErrLocked when another holder is present")

	require.NoError(t, lockerA.Unlock(ctx))
}

func TestLocker_TryLock_Free(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "try-lock-free")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.TryLock(ctx))
	assert.NotEmpty(t, lock.Key())
	require.NoError(t, lock.Unlock(ctx))
}

func TestLocker_CtxCancel_CleansUp(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "ctx-cancel")

	lockerA, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lockerA.Lock(ctx))

	cancelCtx, cancel := context.WithCancel(ctx)

	lockerB, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	bDone := make(chan error, 1)

	go func() {
		bDone <- lockerB.Lock(cancelCtx)
	}()

	time.Sleep(500 * time.Millisecond)

	cancel()

	select {
	case err := <-bDone:
		require.Error(t, err, "B.Lock should return an error after ctx cancel")
	case <-time.After(5 * time.Second):
		t.Fatal("B did not unblock within timeout after ctx cancel")
	}

	require.NoError(t, lockerA.Unlock(ctx))

	lockerC, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lockerC.TryLock(ctx), "C should acquire lock after A and B are gone")
	require.NoError(t, lockerC.Unlock(ctx))
}

func TestLocker_Done_NeverLocked_IsClosed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "done-never")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	select {
	case <-lock.Done():
	default:
		t.Fatal("Done() on a never-locked locker must be already closed")
	}
}

func TestLocker_Done_WhileHeld_IsOpen(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "done-held")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.Lock(ctx))
	t.Cleanup(func() { _ = lock.Unlock(ctx) })

	select {
	case <-lock.Done():
		t.Fatal("Done() must not be closed while the lock is held")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestLocker_Done_ClosedAfterUnlock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "done-unlock")

	lock, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.Lock(ctx))

	doneCh := lock.Done()
	require.NoError(t, lock.Unlock(ctx))

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Done() channel must be closed after Unlock")
	}
}

func TestLocker_Done_FiresOnSessionLoss(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, doneFn := createTestLockerDriver(ctx, t)
	defer doneFn()

	name := testLockerKey(t, "done-session-loss")

	lifeCtx, lifeCancel := context.WithCancel(ctx)

	lock, err := driver.NewLocker(lifeCtx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.Lock(ctx))

	doneCh := lock.Done()

	// Cancel lifetime: keepalive stops, TTL is no longer renewed.
	lifeCancel()

	select {
	case <-doneCh:
	case <-time.After(lockerTestTTL + lockerTestSlack):
		t.Fatal("Done() must be closed with the lifetime context")
	}

	require.NoError(t, lock.Unlock(ctx))
}

func TestLocker_Done_FiresOnKeyLoss(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	lock, err := driver.NewLocker(ctx, testLockerKey(t, "deleted"), locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lock.Lock(ctx))

	cleanupTestKey(ctx, driver, []byte(lock.Key()))

	select {
	case <-lock.Done():
	case <-time.After(lockerTestTTL + lockerTestSlack):
		t.Fatal("Done() must be closed when the key of the holder is gone")
	}

	require.NoError(t, lock.Unlock(ctx))
}

// TestLocker_CutOffHolder cuts the holder off for longer than the TTL: the lock
// goes to the one who waits, and the holder must know it by then.
func TestLocker_CutOffHolder(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	proxy := newTestProxy(t, tcsEndpoints[0])
	name := testLockerKey(t, "cut-off")

	holder, err := tcs.New(proxy.connect(ctx, t)).NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, holder.Lock(ctx))

	proxy.hold()

	waitCtx, cancel := context.WithTimeout(ctx, lockerTestTTL+lockerTestSlack)
	defer cancel()

	next, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, next.Lock(waitCtx))

	select {
	case <-holder.Done():
	default:
		t.Fatal("Done() of the holder must be closed before another one gets the lock")
	}

	// The late requests of the former holder do not hurt the new one.
	proxy.release()
	require.NoError(t, holder.Unlock(ctx))

	contender, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.ErrorIs(t, contender.TryLock(ctx), locker.ErrLocked)
	require.NoError(t, next.Unlock(ctx))
}

// testProxy is a TCP proxy that can hold everything back, as a network does
// that loses the packets: the connections stay open.
type testProxy struct {
	address string

	mu   sync.Mutex
	open chan struct{} // It is closed while the data goes through.
}

func newTestProxy(t *testing.T, target string) *testProxy {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0") //nolint:exhaustruct
	require.NoError(t, err)

	proxy := &testProxy{address: listener.Addr().String(), mu: sync.Mutex{}, open: make(chan struct{})}
	close(proxy.open)

	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}

			server, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", target) //nolint:exhaustruct
			if err != nil {
				_ = client.Close()
				continue
			}

			go proxy.pipe(client, server)
			go proxy.pipe(server, client)
		}
	}()

	return proxy
}

func (p *testProxy) pipe(dst, src net.Conn) {
	defer func() {
		_ = dst.Close()
		_ = src.Close()
	}()

	buf := make([]byte, 4096)

	for {
		size, err := src.Read(buf)
		if err != nil {
			return
		}

		p.mu.Lock()
		open := p.open
		p.mu.Unlock()

		<-open

		_, err = dst.Write(buf[:size])
		if err != nil {
			return
		}
	}
}

func (p *testProxy) hold() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.open = make(chan struct{})
}

func (p *testProxy) release() {
	p.mu.Lock()
	defer p.mu.Unlock()

	close(p.open)
}

func (p *testProxy) connect(ctx context.Context, t *testing.T) *tarantool.Connection {
	t.Helper()

	dialer := tarantool.NetDialer{ //nolint:exhaustruct
		Address:  p.address,
		User:     "client",
		Password: "secret",
	}

	conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{}) //nolint:exhaustruct
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

//nolint:paralleltest // uses a short TTL + real time.Sleep; running in parallel races on shared TTL state.
func TestLocker_LifetimeCtxCancel_KeyExpires(t *testing.T) {
	ctx := context.Background()

	driver, done := createTestLockerDriver(ctx, t)
	defer done()

	name := testLockerKey(t, "lifetime-expire")

	lifeCtx, lifeCancel := context.WithCancel(ctx)

	lockerA, err := driver.NewLocker(lifeCtx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lockerA.Lock(ctx))

	// Cancel the lifetime context: keepalive stops, TTL is no longer renewed,
	// and the key expires within lockerTestTTL.
	lifeCancel()

	time.Sleep(lockerTestTTL + lockerTestSlack)

	lockerB, err := driver.NewLocker(ctx, name, locker.WithTTL(lockerTestTTL))
	require.NoError(t, err)

	require.NoError(t, lockerB.TryLock(ctx), "B should acquire lock after A's TTL expired")
	require.NoError(t, lockerB.Unlock(ctx))
}
