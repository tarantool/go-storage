package tcs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2/locker"
	goPredicate "github.com/tarantool/go-storage/v2/predicate"
)

// ErrUnsupportedFeatures is returned by NewLocker when the TCS instance does
// not advertise both the ttl and keepalive features required by the locker.
var ErrUnsupportedFeatures = errors.New("tcs locker: server does not support ttl+keepalive — schema upgrade required")

const (
	// keepaliveDivisor sets keepalive cadence to ttl/keepaliveDivisor; the
	// divisor must satisfy
	// replication_synchro_timeout + RTT < ttl/keepaliveDivisor.
	keepaliveDivisor = 3

	// retryDivisor sets the pause after a failed renewal to a part of the
	// keepalive cadence, maxRetryPause bounds it for a long TTL.
	retryDivisor  = 4
	maxRetryPause = time.Second

	// marginDivisor sets the part of the TTL by which the holder gives the lock
	// up earlier than the server does: a timer may fire late on a busy machine,
	// and the clocks may differ in speed.
	marginDivisor = 20

	// cleanupTimeout bounds the removal of a key that is no longer needed: the
	// server removes it by the TTL anyway.
	cleanupTimeout = 5 * time.Second
)

// tcsLocker implements "smallest mod_revision wins" locking over the prefix
// `name + "/"`. Each attempt writes a unique ephemeral key with a TTL renewed
// at ttl/3 cadence, which assumes replication_synchro_timeout + RTT < ttl/3
// on a healthy cluster.
type tcsLocker struct {
	conn   Client
	name   string
	value  string
	ttlSec int
	//nolint:containedctx // lifeCtx scopes the locker; cancellation aborts a blocking Lock.
	lifeCtx context.Context

	mu sync.Mutex
	// lease is the one of the last successful acquire until Unlock, whether it
	// has ended or not.
	lease *lockLease
}

// lockLease is the right of one attempt to its key. It ends with the lifetime
// context, with Unlock, when the server says that the key is gone, and when the
// TTL runs out by the local clock.
type lockLease struct {
	key string
	//nolint:containedctx // ctx is the state of the lease: it is done when the lease has ended.
	ctx context.Context
	// end ends the lease. It may be called many times.
	end context.CancelFunc
	// expiry ends the lease shortly before the TTL runs out. The time is counted
	// by the monotonic clock from before the request that made the server count,
	// so the lease ends here earlier than the key does there.
	expiry *time.Timer
}

//nolint:gochecknoglobals // shared pre-closed channel returned when no acquire has happened.
var closedDone = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)

	return ch
}()

var (
	_ locker.Locker       = (*tcsLocker)(nil)
	_ locker.Fencer       = (*tcsLocker)(nil)
	_ locker.HolderReader = (*Driver)(nil)
)

// NewLocker requires name to start with '/' and not end with '/' (e.g.
// "/my/lock"). Cancel ctx to stop the keepalive goroutine: Done is closed at
// once, and the key stays on the server until its TTL runs out or Unlock is
// called.
//
// Done is closed no later than the TTL runs out on the server, also when the
// server cannot be reached. A renewal that fails is tried again within the TTL.
// If the key goes earlier than that, because it was deleted or the clock of the
// server jumped, Done is closed by the next renewal, within a third of the TTL.
//
// The TTL is rounded down to whole seconds, one second is the least.
//
// Returns ErrUnsupportedFeatures if the TCS server does not advertise
// features.ttl and features.keepalive.
func (d *Driver) NewLocker(ctx context.Context, name string, opts ...locker.Option) (locker.Locker, error) {
	err := locker.ValidateName(name)
	if err != nil {
		return nil, err //nolint:wrapcheck // ValidateName returns a complete, locker-prefixed error.
	}

	hasTTL, hasKeepalive, err := infoFeatures(ctx, d.conn)
	if err != nil {
		return nil, fmt.Errorf("tcs locker: NewLocker: %w", err)
	}

	if !hasTTL || !hasKeepalive {
		return nil, ErrUnsupportedFeatures
	}

	options := locker.ApplyOptions(opts)

	ttlSec := max(int(options.TTL.Seconds()), 1)

	return &tcsLocker{ //nolint:exhaustruct // mutable state fields are zero-initialized by design.
		conn:    d.conn,
		name:    name,
		value:   string(options.Value),
		ttlSec:  ttlSec,
		lifeCtx: ctx,
	}, nil
}

// ReadHolder implements locker.HolderReader. The holder is the key under
// name + "/" with the smallest mod_revision, as for Lock.
func (d *Driver) ReadHolder(ctx context.Context, name string) (locker.Holder, bool, error) {
	err := locker.ValidateName(name)
	if err != nil {
		return locker.Holder{}, false, err //nolint:wrapcheck // ValidateName returns a complete, locker-prefixed error.
	}

	entries, err := getPrefix(ctx, d.conn, name+"/")
	if err != nil {
		return locker.Holder{}, false, fmt.Errorf("tcs locker: read holder of %s: %w", name, err)
	}

	if len(entries) == 0 {
		return locker.Holder{Key: "", Value: nil}, false, nil
	}

	first := slices.MinFunc(entries, func(a, b lockEntry) int {
		return cmp.Compare(a.ModRevision, b.ModRevision)
	})

	return locker.Holder{Key: first.Path, Value: []byte(first.Value)}, true, nil
}

func (l *tcsLocker) Lock(ctx context.Context) error {
	err := l.acquire(ctx, true)
	if err != nil {
		return fmt.Errorf("tcs locker: lock %s: %w", l.name, err)
	}

	return nil
}

func (l *tcsLocker) TryLock(ctx context.Context) error {
	err := l.acquire(ctx, false)

	switch {
	case errors.Is(err, locker.ErrLocked):
		return locker.ErrLocked
	case err != nil:
		return fmt.Errorf("tcs locker: try-lock %s: %w", l.name, err)
	default:
		return nil
	}
}

func (l *tcsLocker) Unlock(ctx context.Context) error {
	l.mu.Lock()
	lease := l.lease

	l.lease = nil
	l.mu.Unlock()

	if lease == nil {
		return locker.ErrLockReleased
	}

	// A renewal in flight is canceled. If the server carries it out after the
	// deletion, it finds no key and does not create one.
	lease.end()

	err := deletePath(ctx, l.conn, lease.key)
	if err != nil {
		return fmt.Errorf("tcs locker: unlock %s: %w", l.name, err)
	}

	return nil
}

func (l *tcsLocker) Done() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.lease == nil {
		return closedDone
	}

	return l.lease.ctx.Done()
}

func (l *tcsLocker) Key() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.lease == nil {
		return ""
	}

	return l.lease.key
}

// Fence implements locker.Fencer. The key is of this acquisition alone and is
// never written again, so it is there only while the lock is held.
func (l *tcsLocker) Fence() (goPredicate.Predicate, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	switch {
	case l.lease == nil:
		return nil, locker.ErrLockReleased
	case l.lease.ctx.Err() != nil:
		return nil, locker.ErrSessionExpired
	default:
		return goPredicate.VersionNotEqual([]byte(l.lease.key), 0), nil
	}
}

func (l *tcsLocker) ttl() time.Duration {
	return time.Duration(l.ttlSec) * time.Second
}

// leaseTime is how long a lease lasts from before the request that wrote or
// renewed the key.
func (l *tcsLocker) leaseTime() time.Duration {
	return l.ttl() - l.ttl()/marginDivisor
}

// acquire puts a key of its own into the queue and returns nil when it is the
// first one there. Until then it waits if wait is set, and returns
// locker.ErrLocked otherwise.
func (l *tcsLocker) acquire(ctx context.Context, wait bool) error {
	l.mu.Lock()
	last := l.lease
	l.mu.Unlock()

	if last != nil {
		if last.ctx.Err() == nil {
			return nil
		}

		// The lock was lost, but the key may still be there, and the new one
		// would wait for it.
		l.removeKey(ctx, last.key)
	}

	if l.lifeCtx.Err() != nil {
		return fmt.Errorf("lifetime context: %w", l.lifeCtx.Err())
	}

	lease := l.newLease()

	err := l.takeTurn(ctx, lease, wait)
	if err != nil {
		lease.end()
		lease.expiry.Stop()

		// The key may be there even if the write of it failed. It must be
		// removed even when ctx is already canceled.
		l.removeKey(context.WithoutCancel(ctx), lease.key)

		return err
	}

	l.mu.Lock()
	l.lease = lease
	l.mu.Unlock()

	return nil
}

func (l *tcsLocker) newLease() *lockLease {
	ctx, end := context.WithCancel(l.lifeCtx)

	return &lockLease{
		key:    l.name + "/" + uuid.NewString(),
		ctx:    ctx,
		end:    end,
		expiry: time.AfterFunc(l.leaseTime(), end),
	}
}

// takeTurn writes the key of the lease, keeps it alive and waits until no other
// key is before it.
func (l *tcsLocker) takeTurn(ctx context.Context, lease *lockLease, wait bool) error {
	// No request outlives the lease.
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	defer context.AfterFunc(lease.ctx, cancel)() //nolint:contextcheck // the lease has a context of its own.

	sent := time.Now()

	myRev, err := putWithTTL(reqCtx, l.conn, lease.key, l.value, l.ttlSec)
	if err != nil {
		return l.reasonOr(ctx, lease, err)
	}

	go l.keepaliveLoop(lease, sent) //nolint:contextcheck // it lives as long as the lease, not as ctx.

	var (
		watched  string
		watcher  tarantool.Watcher
		notified = make(chan struct{}, 1)
	)

	defer func() {
		if watcher != nil {
			watcher.Unregister()
		}
	}()

	for {
		entries, err := getPrefix(reqCtx, l.conn, l.name+"/")
		if err != nil {
			return l.reasonOr(ctx, lease, fmt.Errorf("list: %w", err))
		}

		predecessor, queued := findPredecessor(entries, myRev)

		switch {
		case !queued || lease.ctx.Err() != nil:
			return l.reasonOr(ctx, lease, locker.ErrSessionExpired)
		case predecessor == "":
			return nil
		case !wait:
			return locker.ErrLocked
		}

		// A new watcher is notified at once, so the queue is read again after
		// the watcher of a predecessor is there: the predecessor may have gone
		// before that. The watcher then stays until the predecessor changes.
		if predecessor != watched {
			if watcher != nil {
				watcher.Unregister()
			}

			watched = predecessor

			watcher, err = l.conn.NewWatcher("config.storage:"+watched, func(_ tarantool.WatchEvent) {
				select {
				case notified <- struct{}{}:
				default:
				}
			})
			if err != nil {
				watcher = nil

				return l.reasonOr(ctx, lease, fmt.Errorf("watch: %w", err))
			}
		}

		select {
		case <-notified:
		case <-reqCtx.Done():
			return l.reasonOr(ctx, lease, reqCtx.Err())
		}
	}
}

// reasonOr returns why the attempt has to stop if a context or the lease has
// ended, and err otherwise.
func (l *tcsLocker) reasonOr(ctx context.Context, lease *lockLease, err error) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err() //nolint:wrapcheck // Lock and TryLock wrap it.
	case l.lifeCtx.Err() != nil:
		return fmt.Errorf("lifetime context: %w", l.lifeCtx.Err())
	case lease.ctx.Err() != nil:
		return locker.ErrSessionExpired
	default:
		return err
	}
}

// removeKey deletes the key if the server can be reached.
func (l *tcsLocker) removeKey(ctx context.Context, key string) {
	ctx, cancel := context.WithTimeout(ctx, min(l.ttl(), cleanupTimeout))
	defer cancel()

	_ = deletePath(ctx, l.conn, key)
}

// keepaliveLoop renews the key until the lease ends. sent is the time before
// the request that wrote the key.
func (l *tcsLocker) keepaliveLoop(lease *lockLease, sent time.Time) {
	defer lease.expiry.Stop()

	interval := l.ttl() / keepaliveDivisor

	next := time.NewTimer(time.Until(sent.Add(interval)))
	defer next.Stop()

	for {
		select {
		case <-lease.ctx.Done():
			return
		case <-next.C:
		}

		sent = time.Now()

		// A try that hangs must leave time for another one.
		ctx, cancel := context.WithTimeout(lease.ctx, interval)
		alive, err := keepalivePath(ctx, l.conn, lease.key, l.ttlSec)

		cancel()

		switch {
		case err != nil:
			// The key lives on for the rest of its TTL.
			next.Reset(min(interval/retryDivisor, maxRetryPause))
		case !alive:
			lease.end()
			return
		default:
			lease.expiry.Reset(time.Until(sent.Add(l.leaseTime())))
			next.Reset(time.Until(sent.Add(interval)))
		}
	}
}

// findPredecessor returns the path of the entry with the largest mod_revision
// strictly less than myRev, or "" when none exists, and whether the entry with
// myRev is there itself.
func findPredecessor(entries []lockEntry, myRev int64) (string, bool) {
	var (
		predecessor lockEntry
		queued      bool
	)

	for _, e := range entries {
		switch {
		case e.ModRevision == myRev:
			queued = true
		case e.ModRevision < myRev && e.ModRevision > predecessor.ModRevision:
			predecessor = e
		}
	}

	return predecessor.Path, queued
}
