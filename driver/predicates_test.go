// Package driver_test checks that all the drivers behave alike.
//
// The tests are not parallel, as they look at the revision of the whole storage.
//
//nolint:paralleltest
package driver_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcshelper "github.com/tarantool/go-tarantool/v3/test_helpers/tcs"

	"github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/connect"
	"github.com/tarantool/go-storage/v2/driver/dummy"
	"github.com/tarantool/go-storage/v2/kv"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
	etcdtest "github.com/tarantool/go-storage/v2/test_helpers/etcd"
)

const testTimeout = 60 * time.Second

var (
	sharedEtcd *etcdtest.LazyCluster //nolint:gochecknoglobals
	sharedTCS  *tcshelper.TCS        //nolint:gochecknoglobals
)

func TestMain(m *testing.M) {
	flag.Parse()

	sharedEtcd = etcdtest.NewLazyCluster(etcdtest.ClusterConfig{Size: 1}) //nolint:exhaustruct

	instance, err := tcshelper.Start(0)
	switch {
	case errors.Is(err, tcshelper.ErrNotSupported):
		fmt.Println("TcS is not supported:", err) //nolint:forbidigo
	case err != nil:
		fmt.Println("Failed to start TCS:", err) //nolint:forbidigo
	default:
		sharedTCS = &instance
	}

	os.Exit(func() int {
		defer sharedEtcd.Terminate()
		defer func() {
			if sharedTCS != nil {
				sharedTCS.Stop()
			}
		}()

		return m.Run()
	}())
}

// forEachDriver runs the test on every driver, in a namespace of its own.
func forEachDriver(t *testing.T, test func(ctx context.Context, t *testing.T, stor storage.Storage)) {
	t.Helper()

	backends := map[string]func(ctx context.Context, t *testing.T) storage.Storage{
		"dummy": func(_ context.Context, _ *testing.T) storage.Storage {
			return storage.NewStorage(dummy.New())
		},
		"etcd": func(ctx context.Context, t *testing.T) storage.Storage {
			t.Helper()

			if testing.Short() {
				t.Skip("skipping integration tests in short mode")
			}

			stor, cleanup, err := connect.NewEtcdStorage(ctx, connect.Config{ //nolint:exhaustruct
				Endpoints: sharedEtcd.EndpointsGRPC(),
			})
			require.NoError(t, err)
			t.Cleanup(cleanup)

			return stor
		},
		"tcs": func(ctx context.Context, t *testing.T) storage.Storage {
			t.Helper()

			if sharedTCS == nil {
				t.Skip("TCS is unsupported or Tarantool isn't found")
			}

			if testing.Short() {
				t.Skip("skipping integration tests in short mode")
			}

			user, password := sharedTCS.Credentials()

			stor, cleanup, err := connect.NewTCSStorage(ctx, connect.Config{ //nolint:exhaustruct
				Endpoints: sharedTCS.Endpoints(),
				Username:  user,
				Password:  password,
			})
			require.NoError(t, err)
			t.Cleanup(cleanup)

			return stor
		},
	}

	for name, open := range backends {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
			t.Cleanup(cancel)

			stor, err := storage.Prefixed("/"+t.Name(), open(ctx, t))
			require.NoError(t, err)

			test(ctx, t, stor)
		})
	}
}

// put stores the values in one transaction and returns its revision.
func put(ctx context.Context, t *testing.T, stor storage.Storage, keys ...string) int64 {
	t.Helper()

	ops := make([]operation.Operation, 0, len(keys)+1)
	for _, key := range keys {
		ops = append(ops, operation.Put([]byte(key), []byte("stored")))
	}

	_, err := stor.Tx(ctx).Then(ops...).Commit()
	require.NoError(t, err)

	return get(ctx, t, stor, keys[0])[0].ModRevision
}

func get(ctx context.Context, t *testing.T, stor storage.Storage, key string) []kv.KeyValue {
	t.Helper()

	response, err := stor.Tx(ctx).Then(operation.Get([]byte(key))).Commit()
	require.NoError(t, err)
	require.Len(t, response.Results, 1)

	return response.Results[0].Values
}

// checkBranch commits a transaction with the predicates and checks that the
// expected branch, and nothing else, was carried out, and that it was done once.
func checkBranch(
	ctx context.Context,
	t *testing.T,
	stor storage.Storage,
	expected bool,
	predicates ...predicate.Predicate,
) {
	t.Helper()

	before := put(ctx, t, stor, "/before")

	response, err := stor.Tx(ctx).
		If(predicates...).
		Then(
			operation.Put([]byte("/then"), []byte("1")),
			operation.Get([]byte("/then")),
		).
		Else(
			operation.Put([]byte("/else"), []byte("1")),
			operation.Get([]byte("/before")),
			operation.Get([]byte("/else")),
		).
		Commit()
	require.NoError(t, err)
	require.Equal(t, expected, response.Succeeded)

	done, left, results := "/then", "/else", 2
	if !expected {
		done, left, results = "/else", "/then", 3
	}

	require.Len(t, response.Results, results)

	last := response.Results[results-1].Values
	require.Len(t, last, 1)
	assert.Equal(t, done, string(last[0].Key))
	assert.Equal(t, before+1, last[0].ModRevision, "the branch is to be the next change of the storage")

	assert.Equal(t, last, get(ctx, t, stor, done))
	assert.Empty(t, get(ctx, t, stor, left))
	assert.Equal(t, before+2, put(ctx, t, stor, "/before"), "nothing is to be written after the transaction")
}

func TestPredicates_AbsentKey(t *testing.T) {
	key := []byte("/key")

	tests := []struct {
		name     string
		pred     predicate.Predicate
		expected bool
	}{
		{"version equal to 0", predicate.VersionEqual(key, 0), true},
		{"version equal", predicate.VersionEqual(key, 5), false},
		{"version not equal to 0", predicate.VersionNotEqual(key, 0), false},
		{"version not equal", predicate.VersionNotEqual(key, 5), true},
		{"version greater than 0", predicate.VersionGreater(key, 0), false},
		{"version greater", predicate.VersionGreater(key, 5), false},
		{"version greater than -1", predicate.VersionGreater(key, -1), true},
		{"version less than 0", predicate.VersionLess(key, 0), false},
		{"version less", predicate.VersionLess(key, 5), true},
		{"version less than the maximum", predicate.VersionLess(key, math.MaxInt64), true},
		{"value equal", predicate.ValueEqual(key, "stored"), false},
		{"value equal to nothing", predicate.ValueEqual(key, ""), false},
		{"value not equal", predicate.ValueNotEqual(key, "stored"), false},
		{"value not equal to nothing", predicate.ValueNotEqual(key, ""), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachDriver(t, func(ctx context.Context, t *testing.T, stor storage.Storage) {
				t.Helper()
				checkBranch(ctx, t, stor, tt.expected, tt.pred)
			})
		})
	}
}

func TestPredicates_PresentKey(t *testing.T) {
	key := []byte("/key")

	tests := []struct {
		name     string
		pred     func(version int64) predicate.Predicate
		expected bool
	}{
		{"version equal to 0", func(int64) predicate.Predicate { return predicate.VersionEqual(key, 0) }, false},
		{"version equal", func(v int64) predicate.Predicate { return predicate.VersionEqual(key, v) }, true},
		{"version equal to another", func(v int64) predicate.Predicate {
			return predicate.VersionEqual(key, v+1)
		}, false},
		{"version not equal to 0", func(int64) predicate.Predicate { return predicate.VersionNotEqual(key, 0) }, true},
		{"version not equal", func(v int64) predicate.Predicate { return predicate.VersionNotEqual(key, v) }, false},
		{"version not equal to another", func(v int64) predicate.Predicate {
			return predicate.VersionNotEqual(key, v+1)
		}, true},
		{"version greater than 0", func(int64) predicate.Predicate { return predicate.VersionGreater(key, 0) }, true},
		{"version greater", func(v int64) predicate.Predicate { return predicate.VersionGreater(key, v) }, false},
		{"version less than 0", func(int64) predicate.Predicate { return predicate.VersionLess(key, 0) }, false},
		{"version less", func(v int64) predicate.Predicate { return predicate.VersionLess(key, v+1) }, true},
		{"value equal", func(int64) predicate.Predicate { return predicate.ValueEqual(key, "stored") }, true},
		{"value equal to another", func(int64) predicate.Predicate {
			return predicate.ValueEqual(key, "other")
		}, false},
		{"value not equal", func(int64) predicate.Predicate { return predicate.ValueNotEqual(key, "stored") }, false},
		{"value not equal to another", func(int64) predicate.Predicate {
			return predicate.ValueNotEqual(key, "other")
		}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachDriver(t, func(ctx context.Context, t *testing.T, stor storage.Storage) {
				t.Helper()
				checkBranch(ctx, t, stor, tt.expected, tt.pred(put(ctx, t, stor, string(key))))
			})
		})
	}
}

// TestPredicates_AbsentAndPresentKeys checks transactions with some predicates,
// one of which at least is on an absent key.
func TestPredicates_AbsentAndPresentKeys(t *testing.T) {
	var (
		absent  = []byte("/absent")
		another = []byte("/another")
		present = []byte("/present")
	)

	tests := []struct {
		name     string
		preds    []predicate.Predicate
		expected bool
	}{
		{"is there and has the version", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 0), predicate.VersionEqual(absent, 5),
		}, false},
		{"both are true for the absent key", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.VersionLess(absent, 5),
		}, true},
		{"one is false for the absent key", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.ValueNotEqual(absent, "stored"),
		}, false},
		{"two absent keys", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.VersionLess(another, 5),
		}, true},
		{"the second absent key is false", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.VersionEqual(another, 5),
		}, false},
		{"the present key is true", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.ValueEqual(present, "stored"),
			predicate.VersionNotEqual(present, 0),
		}, true},
		{"the value of the present key is false", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.ValueEqual(present, "other"),
		}, false},
		{"the presence of the present key is false", []predicate.Predicate{
			predicate.VersionNotEqual(absent, 5), predicate.VersionEqual(present, 0),
		}, false},
		{"the absent key is false and the present one is true", []predicate.Predicate{
			predicate.ValueEqual(present, "stored"), predicate.ValueEqual(absent, "stored"),
		}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachDriver(t, func(ctx context.Context, t *testing.T, stor storage.Storage) {
				t.Helper()
				put(ctx, t, stor, string(present))
				checkBranch(ctx, t, stor, tt.expected, tt.preds...)
			})
		})
	}
}

// TestPredicates_Prefix checks the only question that can be asked about a
// prefix: whether there is anything under it.
func TestPredicates_Prefix(t *testing.T) {
	var (
		prefix = []byte("/dir/")
		root   = []byte("/")
		empty  = []byte("/empty/")
	)

	tests := []struct {
		name     string
		keys     []string
		preds    []predicate.Predicate
		expected bool
	}{
		{"nothing is there", nil, []predicate.Predicate{predicate.VersionEqual(prefix, 0)}, true},
		{"nothing is there, asked for something", nil, []predicate.Predicate{
			predicate.VersionNotEqual(prefix, 0),
		}, false},
		{"one key", []string{"/dir/a"}, []predicate.Predicate{predicate.VersionEqual(prefix, 0)}, false},
		{"one key, asked for something", []string{"/dir/a"}, []predicate.Predicate{
			predicate.VersionNotEqual(prefix, 0),
		}, true},
		{"two keys", []string{"/dir/a", "/dir/b/c"}, []predicate.Predicate{predicate.VersionEqual(prefix, 0)}, false},
		{"two keys, asked for something", []string{"/dir/a", "/dir/b/c"}, []predicate.Predicate{
			predicate.VersionNotEqual(prefix, 0),
		}, true},
		{"the neighbours do not count", []string{"/dir", "/dir-2/a", "/di/r"}, []predicate.Predicate{
			predicate.VersionEqual(prefix, 0),
		}, true},
		{"the root", nil, []predicate.Predicate{predicate.VersionNotEqual(root, 0)}, true},
		{"with an absent key, true", []string{"/dir/a", "/dir/b"}, []predicate.Predicate{
			predicate.VersionNotEqual(prefix, 0), predicate.VersionEqual(empty, 0),
			predicate.VersionNotEqual([]byte("/absent"), 5),
		}, true},
		{"with an absent key, false", []string{"/dir/a", "/dir/b"}, []predicate.Predicate{
			predicate.VersionEqual(prefix, 0), predicate.VersionNotEqual([]byte("/absent"), 5),
		}, false},
		{"with an absent key, nothing is there", nil, []predicate.Predicate{
			predicate.VersionNotEqual(prefix, 0), predicate.VersionNotEqual([]byte("/absent"), 5),
		}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachDriver(t, func(ctx context.Context, t *testing.T, stor storage.Storage) {
				t.Helper()

				if len(tt.keys) > 0 {
					put(ctx, t, stor, tt.keys...)
				}

				checkBranch(ctx, t, stor, tt.expected, tt.preds...)
			})
		})
	}
}

// TestPredicates_LostToDeletion is the usual end of a compare-and-swap that lost
// against a deletion.
func TestPredicates_LostToDeletion(t *testing.T) {
	forEachDriver(t, func(ctx context.Context, t *testing.T, stor storage.Storage) {
		t.Helper()

		key := []byte("/key")
		version := put(ctx, t, stor, string(key))

		_, err := stor.Tx(ctx).Then(operation.Delete(key)).Commit()
		require.NoError(t, err)

		response, err := stor.Tx(ctx).
			If(predicate.VersionEqual(key, version)).
			Then(operation.Put(key, []byte("new"))).
			Commit()
		require.NoError(t, err)
		assert.False(t, response.Succeeded)
		assert.Empty(t, response.Results)
		assert.Empty(t, get(ctx, t, stor, string(key)))
	})
}

// TestPredicates_ConcurrentDeletion checks that the predicates and the operations
// belong to one moment while the key appears and disappears: each branch reads the
// key itself, and what it reads has to agree with the answer.
func TestPredicates_ConcurrentDeletion(t *testing.T) {
	const (
		workers      = 4
		transactions = 50
	)

	forEachDriver(t, func(ctx context.Context, t *testing.T, stor storage.Storage) {
		t.Helper()

		var (
			key     = []byte("/key")
			other   = []byte("/other")
			version = put(ctx, t, stor, string(key))
			stop    = make(chan struct{})
			changer sync.WaitGroup
			readers sync.WaitGroup
		)

		changer.Go(func() {
			for {
				for _, op := range []operation.Operation{operation.Delete(key), operation.Put(key, []byte("stored"))} {
					_, err := stor.Tx(ctx).Then(op).Commit()
					assert.NoError(t, err)
				}

				select {
				case <-stop:
					return
				default:
				}
			}
		})

		check := func(succeeded bool, values []kv.KeyValue, holds func(kv kv.KeyValue) bool) {
			var found kv.KeyValue
			if len(values) > 0 {
				found = values[0]
			}

			assert.Equal(t, holds(found), succeeded, "the answer does not agree with %+v", found)
		}

		for range workers {
			readers.Go(func() {
				for range transactions {
					// True for the absent key: /other is not there.
					response, err := stor.Tx(ctx).
						If(predicate.ValueEqual(key, "stored"), predicate.VersionLess(other, 1)).
						Then(operation.Get(key)).
						Else(operation.Get(key)).
						Commit()
					if assert.NoError(t, err) {
						check(response.Succeeded, response.Results[0].Values, func(found kv.KeyValue) bool {
							return string(found.Value) == "stored"
						})
					}

					response, err = stor.Tx(ctx).
						If(predicate.VersionGreater(key, version)).
						Then(operation.Get(key)).
						Else(operation.Get(key)).
						Commit()
					if assert.NoError(t, err) {
						check(response.Succeeded, response.Results[0].Values, func(found kv.KeyValue) bool {
							return found.ModRevision > version
						})
					}
				}
			})
		}

		readers.Wait()
		close(stop)
		changer.Wait()
	})
}
