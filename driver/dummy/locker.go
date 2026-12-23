package dummy

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/tarantool/go-storage/v2/kv"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/predicate"
)

type dummyLockEntry struct {
	mu sync.Mutex
}

// heldLock is a lock that somebody holds. The dummy driver keeps the locks
// apart from the keys, so they do not come up in Range or Watch, but a
// predicate can look at them, see lookup.
type heldLock struct {
	// key is the key of the fence, another one for each acquisition.
	key   string
	value []byte
}

// holdLock notes who holds the lock and returns the condition for that.
func (d *Driver) holdLock(name string, value []byte) predicate.Predicate {
	d.data.mu.Lock()
	defer d.data.mu.Unlock()

	d.data.lockSeq++

	key := fmt.Sprintf("%s/%d", name, d.data.lockSeq)

	d.data.locks[name] = heldLock{key: key, value: value}
	d.data.lockKeys[key] = kv.KeyValue{Key: []byte(key), Value: value, ModRevision: d.data.modRevision}

	return predicate.VersionEqual([]byte(key), d.data.modRevision)
}

func (d *Driver) dropLock(name string) {
	d.data.mu.Lock()
	defer d.data.mu.Unlock()

	delete(d.data.lockKeys, d.data.locks[name].key)
	delete(d.data.locks, name)
}

// ReadHolder implements locker.HolderReader. The key of the holder is the name
// of the lock, as Locker.Key of this driver.
func (d *Driver) ReadHolder(_ context.Context, name string) (locker.Holder, bool, error) {
	err := locker.ValidateName(name)
	if err != nil {
		return locker.Holder{}, false, err //nolint:wrapcheck // ValidateName returns a complete, locker-prefixed error.
	}

	d.data.mu.RLock()
	defer d.data.mu.RUnlock()

	held, ok := d.data.locks[name]
	if !ok {
		return locker.Holder{Key: "", Value: nil}, false, nil
	}

	return locker.Holder{Key: name, Value: bytes.Clone(held.value)}, true, nil
}

func (d *Driver) lockEntryFor(name string) *dummyLockEntry {
	v, _ := d.lockRegistry.LoadOrStore(name, &dummyLockEntry{}) //nolint:exhaustruct
	entry, _ := v.(*dummyLockEntry)

	return entry
}

type dummyLocker struct {
	driver *Driver
	entry  *dummyLockEntry
	//nolint:containedctx // lifeCtx scopes the locker; cancellation aborts a blocking Lock.
	lifeCtx context.Context
	name    string
	value   []byte

	mu    sync.Mutex
	held  bool
	key   string
	fence predicate.Predicate
	done  chan struct{}
}

//nolint:gochecknoglobals // shared pre-closed channel returned when no acquire has happened.
var closedDone = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)

	return ch
}()

var (
	_ locker.Locker       = (*dummyLocker)(nil)
	_ locker.Fencer       = (*dummyLocker)(nil)
	_ locker.HolderReader = (*Driver)(nil)
)

func (d *Driver) NewLocker(ctx context.Context, name string, opts ...locker.Option) (locker.Locker, error) {
	err := locker.ValidateName(name)
	if err != nil {
		return nil, err //nolint:wrapcheck // ValidateName returns a complete, locker-prefixed error.
	}

	options := locker.ApplyOptions(opts)

	return &dummyLocker{ //nolint:exhaustruct // mu/held/key are zero-initialized by design.
		driver:  d,
		entry:   d.lockEntryFor(name),
		lifeCtx: ctx,
		name:    name,
		value:   options.Value,
	}, nil
}

func (dl *dummyLocker) Lock(ctx context.Context) error {
	dl.mu.Lock()
	if dl.held {
		dl.mu.Unlock()
		return nil
	}

	dl.mu.Unlock()

	// sync.Mutex.Lock is not cancellable; run it in a goroutine and select on
	// whichever context fires first.
	acquired := make(chan struct{})

	go func() {
		dl.entry.mu.Lock()
		close(acquired)
	}()

	select {
	case <-acquired:
		dl.setHeld()

		return nil

	case <-ctx.Done():
		go func() {
			<-acquired
			dl.entry.mu.Unlock()
		}()

		return fmt.Errorf("dummy locker: lock: %w", ctx.Err())

	case <-dl.lifeCtx.Done():
		go func() {
			<-acquired
			dl.entry.mu.Unlock()
		}()

		return fmt.Errorf("dummy locker: lock: %w", dl.lifeCtx.Err())
	}
}

func (dl *dummyLocker) TryLock(ctx context.Context) error {
	dl.mu.Lock()
	if dl.held {
		dl.mu.Unlock()
		return nil
	}

	dl.mu.Unlock()

	if !dl.entry.mu.TryLock() {
		return locker.ErrLocked
	}

	dl.setHeld()

	return nil
}

func (dl *dummyLocker) Unlock(_ context.Context) error {
	dl.mu.Lock()
	defer dl.mu.Unlock()

	if !dl.held {
		return locker.ErrLockReleased
	}

	dl.held = false
	dl.key = ""
	dl.fence = nil
	close(dl.done)
	dl.driver.dropLock(dl.name)
	dl.entry.mu.Unlock()

	return nil
}

func (dl *dummyLocker) Done() <-chan struct{} {
	dl.mu.Lock()
	defer dl.mu.Unlock()

	if dl.done == nil {
		return closedDone
	}

	return dl.done
}

func (dl *dummyLocker) Key() string {
	dl.mu.Lock()
	defer dl.mu.Unlock()

	return dl.key
}

// Fence implements locker.Fencer. The predicate has a key of its own, not that
// of Key, which is the same for every holder of the lock.
func (dl *dummyLocker) Fence() (predicate.Predicate, error) {
	dl.mu.Lock()
	defer dl.mu.Unlock()

	if !dl.held {
		return nil, locker.ErrLockReleased
	}

	return dl.fence, nil
}

func (dl *dummyLocker) setHeld() {
	dl.mu.Lock()
	defer dl.mu.Unlock()

	dl.held = true
	dl.key = dl.name
	dl.fence = dl.driver.holdLock(dl.name, dl.value)
	dl.done = make(chan struct{})
}
