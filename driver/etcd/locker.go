package etcd

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	etcd "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/predicate"
)

// lockCleanupTimeout bounds the end of a session that is no longer needed: its
// lease runs out anyway.
const lockCleanupTimeout = 5 * time.Second

type etcdLocker struct {
	client *etcd.Client
	name   string
	value  []byte
	ttlSec int
	//nolint:containedctx // lifeCtx scopes the sessions of the locker.
	lifeCtx context.Context

	stateMu      sync.Mutex
	session      *concurrency.Session
	mu           *concurrency.Mutex
	abandoned    bool // The session has ended with an attempt that failed.
	held         bool
	everAcquired bool
}

//nolint:gochecknoglobals // shared pre-closed channel returned when no acquire has happened.
var closedDone = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)

	return ch
}()

var (
	_ locker.Locker       = (*etcdLocker)(nil)
	_ locker.Fencer       = (*etcdLocker)(nil)
	_ locker.HolderReader = (*Driver)(nil)
)

// NewLocker returns locker.ErrUnsupported unless the Driver was built with
// NewWithLocker: the concurrency package needs the concrete *etcd.Client, which
// the Client interface cannot express, so locking support is a construction-time
// choice rather than a runtime type assertion.
func (d *Driver) NewLocker(ctx context.Context, name string, opts ...locker.Option) (locker.Locker, error) {
	err := locker.ValidateName(name)
	if err != nil {
		return nil, err //nolint:wrapcheck // ValidateName returns a complete, locker-prefixed error.
	}

	if d.lockClient == nil {
		return nil, locker.ErrUnsupported
	}

	options := locker.ApplyOptions(opts)

	ttlSec := int(options.TTL.Seconds())

	session, err := concurrency.NewSession(
		d.lockClient,
		concurrency.WithTTL(ttlSec),
		concurrency.WithContext(ctx),
	)
	if err != nil {
		return nil, fmt.Errorf("etcd locker: create session: %w", err)
	}

	return &etcdLocker{ //nolint:exhaustruct // stateMu and held are zero-initialized by design.
		client:  d.lockClient,
		name:    name,
		value:   options.Value,
		ttlSec:  ttlSec,
		lifeCtx: ctx,
		session: session,
		mu:      concurrency.NewMutex(session, name),
	}, nil
}

// ReadHolder implements locker.HolderReader. The holder is the key under
// name + "/" that was created first, as for concurrency.Mutex. It works for a
// Driver built with New too.
func (d *Driver) ReadHolder(ctx context.Context, name string) (locker.Holder, bool, error) {
	err := locker.ValidateName(name)
	if err != nil {
		return locker.Holder{}, false, err //nolint:wrapcheck // ValidateName returns a complete, locker-prefixed error.
	}

	resp, err := d.client.Txn(ctx).Then(etcd.OpGet(name+"/", etcd.WithFirstCreate()...)).Commit()
	if err != nil {
		return locker.Holder{}, false, fmt.Errorf("etcd locker: read holder of %s: %w", name, err)
	}

	kvs := resp.Responses[0].GetResponseRange().Kvs
	if len(kvs) == 0 {
		return locker.Holder{Key: "", Value: nil}, false, nil
	}

	return locker.Holder{Key: string(kvs[0].Key), Value: kvs[0].Value}, true, nil
}

func (l *etcdLocker) Lock(ctx context.Context) error {
	err := l.acquire(ctx, (*concurrency.Mutex).Lock)
	if err != nil {
		if errors.Is(err, concurrency.ErrLocked) {
			return locker.ErrLocked
		}

		return fmt.Errorf("etcd locker: lock: %w", err)
	}

	return nil
}

func (l *etcdLocker) TryLock(ctx context.Context) error {
	err := l.acquire(ctx, (*concurrency.Mutex).TryLock)
	if err != nil {
		if errors.Is(err, concurrency.ErrLocked) {
			return locker.ErrLocked
		}

		return fmt.Errorf("etcd locker: try-lock: %w", err)
	}

	return nil
}

func (l *etcdLocker) Unlock(ctx context.Context) error {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()

	if !l.held {
		return locker.ErrLockReleased
	}

	err := l.mu.Unlock(ctx)
	if err != nil {
		return fmt.Errorf("etcd locker: unlock: %w", err)
	}

	// Flip held before session.Close so a subsequent Unlock returns
	// ErrLockReleased even if Close fails.
	l.held = false

	err = l.session.Close()
	if err != nil {
		return fmt.Errorf("etcd locker: close session: %w", err)
	}

	return nil
}

func (l *etcdLocker) Key() string {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()

	return l.mu.Key()
}

// Done returns the session's Done channel after the first successful
// Lock/TryLock. Because Unlock closes the underlying session, this Locker can
// only be acquired once; after Unlock the returned channel is the now-closed
// session.Done(), and a fresh acquire requires a new Locker via NewLocker.
func (l *etcdLocker) Done() <-chan struct{} {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()

	if !l.everAcquired {
		return closedDone
	}

	return l.session.Done()
}

// Fence implements locker.Fencer. The key belongs to the session of this Locker
// alone, and Unlock closes the session, so the key is there only while the lock
// is held.
func (l *etcdLocker) Fence() (predicate.Predicate, error) {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()

	if !l.held {
		return nil, locker.ErrLockReleased
	}

	select {
	case <-l.session.Done():
		return nil, locker.ErrSessionExpired
	default:
	}

	return predicate.VersionNotEqual([]byte(l.mu.Key()), 0), nil
}

// acquire runs lock, which is a method of the mutex, unless the lock is held.
func (l *etcdLocker) acquire(ctx context.Context, lock func(*concurrency.Mutex, context.Context) error) error {
	l.stateMu.Lock()
	held, abandoned, session, mutex := l.held, l.abandoned, l.session, l.mu
	l.stateMu.Unlock()

	if held {
		return nil
	}

	var err error

	if abandoned {
		session, mutex, err = l.renewSession(ctx)
		if err != nil {
			return err
		}
	}

	if len(l.value) == 0 {
		err = lock(mutex, ctx)
	} else {
		err = l.lockWithValue(ctx, session, mutex, lock)
	}

	if err != nil {
		if !errors.Is(err, concurrency.ErrLocked) {
			l.abandon(ctx, session)
		}

		return err
	}

	l.stateMu.Lock()
	l.held = true
	l.everAcquired = true
	l.stateMu.Unlock()

	return nil
}

// lockWithValue writes the key with the value of the holder before it runs lock.
//
// concurrency.Mutex creates its key with an empty value, but takes a key that
// its session has already: this is how it survives a Lock that is called again.
// The place in the queue is the create revision of the key, whoever created it.
// So the key, its place and its lease are those the mutex itself would have
// made, and a holder without a value cannot tell the difference.
func (l *etcdLocker) lockWithValue(
	ctx context.Context,
	session *concurrency.Session,
	mutex *concurrency.Mutex,
	lock func(*concurrency.Mutex, context.Context) error,
) error {
	key := fmt.Sprintf("%s/%x", l.name, session.Lease())

	_, err := l.client.Txn(ctx).
		If(etcd.Compare(etcd.CreateRevision(key), "=", 0)).
		Then(etcd.OpPut(key, string(l.value), etcd.WithLease(session.Lease()))).
		Commit()
	if err != nil {
		return err //nolint:wrapcheck // Lock and TryLock wrap it.
	}

	return lock(mutex, ctx)
}

// abandon ends the session of an attempt that failed. A request that was
// canceled may still reach the server and write the key after a deletion of it,
// and the session would keep that key in the way of the others. Without the
// lease the key goes and cannot come back.
func (l *etcdLocker) abandon(ctx context.Context, session *concurrency.Session) {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()

	// After Unlock the session is closed, and the Locker is not for use again.
	if l.everAcquired {
		return
	}

	l.abandoned = true

	session.Orphan()

	// This must be done even when ctx is already canceled.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockCleanupTimeout)
	defer cancel()

	_, _ = l.client.Revoke(ctx, session.Lease())
}

// renewSession opens a session in the place of an abandoned one.
func (l *etcdLocker) renewSession(ctx context.Context) (*concurrency.Session, *concurrency.Mutex, error) {
	ttlSec := l.ttlSec
	if ttlSec <= 0 {
		ttlSec = int(locker.DefaultTTL.Seconds())
	}

	// NewSession would wait for the lease with the lifetime context alone.
	lease, err := l.client.Grant(ctx, int64(ttlSec))
	if err != nil {
		return nil, nil, fmt.Errorf("create lease: %w", err)
	}

	session, err := concurrency.NewSession(
		l.client,
		concurrency.WithTTL(ttlSec),
		concurrency.WithLease(lease.ID),
		concurrency.WithContext(l.lifeCtx), //nolint:contextcheck // the session outlives ctx.
	)
	if err != nil {
		return nil, nil, fmt.Errorf("create session: %w", err)
	}

	mutex := concurrency.NewMutex(session, l.name)

	l.stateMu.Lock()
	l.session, l.mu, l.abandoned = session, mutex, false
	l.stateMu.Unlock()

	return session, mutex, nil
}
