package locker_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	storage "github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/driver/dummy"
	"github.com/tarantool/go-storage/v2/locker"
)

func TestApplyOptions_Value(t *testing.T) {
	t.Parallel()

	assert.Nil(t, locker.ApplyOptions(nil).Value)

	value := []byte("host-1")
	option := locker.WithValue(value)

	// The option keeps what it was given.
	value[0] = 'X'

	opts := locker.ApplyOptions([]locker.Option{option})
	assert.Equal(t, []byte("host-1"), opts.Value)
	assert.Equal(t, locker.DefaultTTL, opts.TTL)
}

func TestReadHolder_Unsupported(t *testing.T) {
	t.Parallel()

	factory := locker.FactoryFunc(func(_ context.Context, _ string, _ ...locker.Option) (locker.Locker, error) {
		return nil, errors.New("must not be called")
	})

	_, held, err := locker.ReadHolder(t.Context(), factory, "/lock")
	require.ErrorIs(t, err, locker.ErrUnsupported)
	assert.False(t, held)

	scoped, err := locker.Prefixed("/ns", factory)
	require.NoError(t, err)

	_, held, err = locker.ReadHolder(t.Context(), scoped, "/lock")
	require.ErrorIs(t, err, locker.ErrUnsupported)
	assert.False(t, held)
}

func TestReadHolder_Prefixed(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	stor := storage.NewStorage(dummy.New())

	scoped, err := locker.Prefixed("/ns", stor.LockerFactory())
	require.NoError(t, err)

	lock, err := scoped.NewLocker(ctx, "/lock", locker.WithValue([]byte("host-1")))
	require.NoError(t, err)

	_, held, err := locker.ReadHolder(ctx, scoped, "/lock")
	require.NoError(t, err)
	assert.False(t, held)

	require.NoError(t, lock.Lock(ctx))

	holder, held, err := locker.ReadHolder(ctx, scoped, "/lock")
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, locker.Holder{Key: lock.Key(), Value: []byte("host-1")}, holder)

	// The factory shares the keys of the storage, so it is the same lock there.
	same, held, err := locker.ReadHolder(ctx, stor, "/ns/lock")
	require.NoError(t, err)
	assert.True(t, held)
	assert.Equal(t, holder, same)

	_, held, err = locker.ReadHolder(ctx, stor, "/lock")
	require.NoError(t, err)
	assert.False(t, held)

	require.NoError(t, lock.Unlock(ctx))
}

func TestFence_Unsupported(t *testing.T) {
	t.Parallel()

	fence, err := locker.Fence(&lockErrorLocker{err: nil})
	require.ErrorIs(t, err, locker.ErrUnsupported)
	assert.Nil(t, fence)
}
