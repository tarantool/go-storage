package locker

import (
	"context"
)

// Holder says who holds a lock.
type Holder struct {
	// Key is what Locker.Key returns to the one who holds the lock.
	Key string
	// Value is what the holder gave to WithValue. It is empty if it gave
	// nothing.
	Value []byte
}

// HolderReader is implemented by the factories of lockers that can tell who
// holds a lock: by all the drivers of this module, and by what storage.NewStorage,
// storage.Prefixed and Prefixed make of them. It is not a part of Factory, so
// that other implementations of Factory stay valid. Call it by ReadHolder.
type HolderReader interface {
	// ReadHolder returns the holder of the lock with the name, and false if
	// nobody holds it.
	ReadHolder(ctx context.Context, name string) (Holder, bool, error)
}

// ReadHolder returns who holds the lock with the name that the factory makes,
// and false if nobody holds it. It neither takes the lock nor waits for it. A
// storage.Storage is a factory too.
//
// The answer is for people and logs: the lock may have gone to another holder
// by the time it is read. A write that needs the lock goes by Fence.
//
// ReadHolder returns ErrUnsupported if the factory is no HolderReader.
func ReadHolder(ctx context.Context, f Factory, name string) (Holder, bool, error) {
	reader, ok := f.(HolderReader)
	if !ok {
		return Holder{}, false, ErrUnsupported
	}

	return reader.ReadHolder(ctx, name) //nolint:wrapcheck // the reader says what failed.
}
