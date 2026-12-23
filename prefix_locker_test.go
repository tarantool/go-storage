package storage_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	storage "github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/driver/dummy"
	"github.com/tarantool/go-storage/v2/internal/mocks"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
)

func commitIf(ctx context.Context, t *testing.T, stor storage.Storage, fence predicate.Predicate) bool {
	t.Helper()

	resp, err := stor.Tx(ctx).If(fence).Then(operation.Put([]byte("/k"), []byte("v"))).Commit()
	require.NoError(t, err)

	return resp.Succeeded
}

func TestPrefixed_Fence(t *testing.T) {
	t.Parallel()

	base := storage.NewStorage(dummy.New())
	other := storage.NewStorage(dummy.New())
	scoped := mustPrefix(t, "/ns", base)
	nested := mustPrefix(t, "/a", mustPrefix(t, "/b", base))

	factory, err := locker.Prefixed("/locks", scoped.LockerFactory())
	require.NoError(t, err)

	cases := []struct {
		name    string
		factory locker.Factory
		stor    storage.Storage
		key     string
	}{
		{"base", base, base, "/lock"},
		{"prefixed", scoped, scoped, "/ns/lock"},
		{"nested", nested, nested, "/a/b/lock"},
		{"empty prefix", mustPrefix(t, "", other), other, "/lock"},
		{"factory of a prefixed storage", factory, scoped, "/ns/locks/lock"},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			lock, err := tt.factory.NewLocker(ctx, "/lock", locker.WithValue([]byte("me")))
			require.NoError(t, err)

			_, err = locker.Fence(lock)
			require.ErrorIs(t, err, locker.ErrLockReleased)

			require.NoError(t, lock.Lock(ctx))
			assert.Equal(t, tt.key, lock.Key(), "the key stays absolute")

			holder, held, err := locker.ReadHolder(ctx, tt.factory, "/lock")
			require.NoError(t, err)
			assert.True(t, held)
			assert.Equal(t, locker.Holder{Key: tt.key, Value: []byte("me")}, holder)

			fence, err := locker.Fence(lock)
			require.NoError(t, err)
			assert.True(t, commitIf(ctx, t, tt.stor, fence))

			require.NoError(t, lock.Unlock(ctx))
			assert.False(t, commitIf(ctx, t, tt.stor, fence))
		})
	}
}

// A driver or a locker that knows nothing of the optional interfaces is valid.
func TestStorage_OptionalLockerInterfaces_Unsupported(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mockDriver := mocks.NewDriverMock(t)

	mockDriver.NewLockerMock.Return(mocks.NewLockerMock(t), nil)

	base := storage.NewStorage(mockDriver)

	for _, stor := range []storage.Storage{base, mustPrefix(t, "/ns", base)} {
		_, held, err := locker.ReadHolder(ctx, stor, "/lock")
		require.ErrorIs(t, err, locker.ErrUnsupported)
		assert.False(t, held)

		lock, err := stor.NewLocker(ctx, "/lock")
		require.NoError(t, err)

		_, err = locker.Fence(lock)
		require.ErrorIs(t, err, locker.ErrUnsupported)
	}
}
