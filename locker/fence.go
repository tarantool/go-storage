package locker

import (
	"github.com/tarantool/go-storage/v2/predicate"
)

// Fencer is implemented by the lockers that can guard a transaction: by those of
// all the drivers of this module, also of a storage.Prefixed. It is not a part
// of Locker, so that other implementations of Locker stay valid. Call it by
// Fence.
type Fencer interface {
	// Fence returns the predicate that is true while the Locker holds the lock.
	Fence() (predicate.Predicate, error)
}

// Fence returns the predicate by which a transaction goes through only while l
// holds the lock:
//
//	fence, err := locker.Fence(lock)
//	...
//	resp, err := stor.Tx(ctx).If(fence).Then(operation.Put(key, value)).Commit()
//
// Done tells a holder that the lock is gone, but a holder that was paused, or
// whose request was on the way for long, may write after that. With the fence
// the storage itself checks the lock at the moment of the write, and
// resp.Succeeded is false if the lock is gone. If the transaction has other
// predicates, any of them may be the reason for that.
//
// The predicate is for the storage whose NewLocker or LockerFactory made l, and
// for no other one, a storage.Prefixed of it included. It is for one
// acquisition: ask for it again after the next Lock.
//
// What the fence does not protect:
//   - a transaction without it, and one of a storage other than that of the lock;
//   - what is not a write to the storage: a file, a call of a service. There the
//     holder can only stop when Done is closed;
//   - what was read before the transaction: another holder may have changed it
//     if l lost the lock in between, but then the transaction fails;
//   - the storage from those who write without the lock.
//
// Fence returns ErrLockReleased if l does not hold the lock, ErrSessionExpired
// if l is known to have lost it, and ErrUnsupported if l is no Fencer.
func Fence(l Locker) (predicate.Predicate, error) {
	fencer, ok := l.(Fencer)
	if !ok {
		return nil, ErrUnsupported
	}

	return fencer.Fence() //nolint:wrapcheck // these are the errors of this package.
}
