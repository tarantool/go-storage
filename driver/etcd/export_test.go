package etcd

import (
	"context"

	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/tarantool/go-storage/v2/locker"
)

// LockBy acquires the lock by a function in the place of the mutex, so that the
// tests can make the mutex fail at a chosen moment.
func LockBy(ctx context.Context, l locker.Locker, lock func(context.Context) error) error {
	//nolint:forcetypeassert // the tests pass nothing else.
	return l.(*etcdLocker).acquire(ctx, func(_ *concurrency.Mutex, ctx context.Context) error {
		return lock(ctx)
	})
}
