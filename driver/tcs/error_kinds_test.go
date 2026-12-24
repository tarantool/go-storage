package tcs_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/driver/tcs"
	"github.com/tarantool/go-storage/v2/internal/tcstest"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
)

const (
	kindTimeout = 60 * time.Second
	// shortTimeout is for a request that is to get no answer.
	shortTimeout = 300 * time.Millisecond
)

// kinds are all the kinds of errors.
var kinds = []error{ //nolint:gochecknoglobals
	driver.ErrPermissionDenied,
	driver.ErrUnauthenticated,
	driver.ErrNotLeader,
	driver.ErrTooLarge,
	driver.ErrOutcomeUnknown,
}

// requireKind checks that the error has this kind and no other.
func requireKind(t *testing.T, err, expected error) {
	t.Helper()

	require.Error(t, err)

	for _, kind := range kinds {
		require.Equal(t, errors.Is(expected, kind), errors.Is(err, kind), "%q of %q", kind, err)
	}
}

// requireRefusal checks the native error in the chain.
func requireRefusal(t *testing.T, err error, code iproto.Error) {
	t.Helper()

	var refusal tarantool.ServerError

	require.ErrorAs(t, err, &refusal)
	require.Equal(t, code, refusal.Code)
}

// startCluster starts a storage of three instances. The test gets a context
// that ends in a reasonable time.
func startCluster(t *testing.T) (context.Context, *tcstest.Cluster) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping integration tests in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), kindTimeout)
	t.Cleanup(cancel)

	cluster, err := tcstest.Start(ctx, 3)
	if errors.Is(err, tcstest.ErrNotSupported) {
		t.Skip("TCS is unsupported or Tarantool isn't found")
	}

	require.NoError(t, err)
	t.Cleanup(cluster.Stop)

	return ctx, cluster
}

func connectTo(ctx context.Context, t *testing.T, instance *tcstest.Instance, user string) *tcs.Driver {
	t.Helper()

	conn, err := tarantool.Connect(ctx, tarantool.NetDialer{ //nolint:exhaustruct
		Address:  instance.Address,
		User:     user,
		Password: tcstest.Password,
	}, tarantool.Opts{}) //nolint:exhaustruct
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return tcs.New(conn)
}

func put(ctx context.Context, drv *tcs.Driver, key, value string) error {
	_, err := drv.Execute(ctx, nil, []operation.Operation{operation.Put([]byte(key), []byte(value))}, nil)

	return err
}

// stored returns the keys under the prefix.
func stored(ctx context.Context, t *testing.T, drv *tcs.Driver, prefix string) []string {
	t.Helper()

	response, err := drv.Execute(ctx, nil, []operation.Operation{operation.Get([]byte(prefix))}, nil)
	require.NoError(t, err)

	keys := make([]string, 0, len(response.Results[0].Values))
	for _, value := range response.Results[0].Values {
		keys = append(keys, string(value.Key))
	}

	return keys
}

//nolint:paralleltest,tparallel // The subtests share the storage and change its state.
func TestDriver_Execute_ErrorKinds(t *testing.T) {
	t.Parallel()

	ctx, cluster := startCluster(t)

	instance, err := cluster.WaitReady(ctx)
	require.NoError(t, err)

	followers := cluster.Others(instance)
	leader := connectTo(ctx, t, instance, tcstest.User)
	require.NoError(t, put(ctx, leader, "/there", "value"))

	t.Run("no right", func(t *testing.T) {
		nobody := connectTo(ctx, t, instance, tcstest.UserWithoutRights)

		err := put(ctx, nobody, "/denied", "value")
		requireKind(t, err, driver.ErrPermissionDenied)
		requireRefusal(t, err, iproto.ER_ACCESS_DENIED)
	})

	t.Run("too large", func(t *testing.T) {
		err := put(ctx, leader, "/large", strings.Repeat("x", 1<<20))
		requireKind(t, err, driver.ErrTooLarge)
		requireRefusal(t, err, iproto.ER_PROC_LUA)
	})

	t.Run("follower", func(t *testing.T) {
		follower := connectTo(ctx, t, followers[0], tcstest.User)
		write := []operation.Operation{operation.Put([]byte("/follower"), []byte("value"))}
		isFalse := []predicate.Predicate{predicate.VersionEqual([]byte("/there"), 0)}

		_, err := follower.Execute(ctx, nil, write, nil)
		requireKind(t, err, driver.ErrNotLeader)
		requireRefusal(t, err, iproto.ER_PROC_LUA)

		_, err = follower.Execute(ctx, isFalse, nil, write)
		requireKind(t, err, driver.ErrNotLeader)

		// The write is not reached, and the error names the leader by its UUID.
		_, err = follower.Execute(ctx, isFalse, write, nil)
		requireKind(t, err, driver.ErrNotLeader)
		requireRefusal(t, err, iproto.ER_READONLY)

		require.Empty(t, stored(ctx, t, leader, "/follower"))
	})

	t.Run("no leader in the pool", func(t *testing.T) {
		conn, err := pool.New(ctx, []pool.Instance{{
			Name: "follower",
			Dialer: tarantool.NetDialer{ //nolint:exhaustruct
				Address:  followers[0].Address,
				User:     tcstest.User,
				Password: tcstest.Password,
			},
			Opts: tarantool.Opts{}, //nolint:exhaustruct
		}})
		require.NoError(t, err)

		adapter := pool.NewConnectorAdapter(conn, pool.ModeRW)

		defer func() { _ = adapter.Close() }()

		err = put(ctx, tcs.New(adapter), "/pool", "value")
		requireKind(t, err, driver.ErrNotLeader)
		require.ErrorIs(t, err, pool.ErrNoRwInstance)
	})

	t.Run("context has ended before", func(t *testing.T) {
		ended, cancel := context.WithCancel(ctx)
		cancel()

		err := put(ended, leader, "/ended", "value")
		requireKind(t, err, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, stored(ctx, t, leader, "/ended"))
	})

	// The last one: it loses the leader.
	t.Run("no majority", func(t *testing.T) {
		for _, follower := range followers {
			require.NoError(t, follower.Freeze())
		}

		// It waits for the others, and nobody knows how long.
		short, cancel := context.WithTimeout(ctx, shortTimeout)
		defer cancel()

		err := put(short, leader, "/unanswered", "value")
		requireKind(t, err, driver.ErrOutcomeUnknown)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		// A read has no outcome.
		short, cancel = context.WithTimeout(ctx, shortTimeout)
		defer cancel()

		_, err = leader.Execute(short, nil, []operation.Operation{operation.Get([]byte("/there"))}, nil)
		require.Error(t, err)
		require.NotErrorIs(t, err, driver.ErrOutcomeUnknown)

		// Now the storage knows that it is alone, and refuses at once.
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			answer, err := instance.Eval(ctx, "return config.storage.info.status")
			assert.NoError(collect, err)
			assert.Equal(collect, []any{"disconnected"}, answer)
		}, kindTimeout, shortTimeout)

		err = put(ctx, leader, "/refused", "value")
		requireKind(t, err, driver.ErrNotLeader)
		require.ErrorContains(t, err, "bad storage status")

		for _, follower := range followers {
			require.NoError(t, follower.Thaw())
		}

		instance, err := cluster.WaitReady(ctx)
		require.NoError(t, err)

		leader := connectTo(ctx, t, instance, tcstest.User)
		require.Empty(t, stored(ctx, t, leader, "/refused"))
	})
}

// TestDriver_Execute_OutcomeUnknown_GivenUp checks what the errors of a leader
// that has given a transaction up are worth: the others have received it, and
// the next leader carries it out.
func TestDriver_Execute_OutcomeUnknown_GivenUp(t *testing.T) {
	t.Parallel()

	ctx, cluster := startCluster(t)

	instance, err := cluster.WaitReady(ctx)
	require.NoError(t, err)

	// The leader will never have enough confirmations.
	_, err = instance.Eval(ctx, `box.cfg({
		election_fencing_mode = 'off',
		replication_synchro_quorum = 4,
		replication_synchro_timeout = 1000,
	})`)
	require.NoError(t, err)

	const queueLength = "return box.info.synchro.queue.len"

	leader := connectTo(ctx, t, instance, tcstest.User)
	errs := make([]chan error, 0, 2)

	for idx, key := range []string{"/first", "/second"} {
		result := make(chan error, 1)

		errs = append(errs, result)

		go func() { result <- put(ctx, leader, key, "value") }()

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			for _, instance := range cluster.Instances {
				answer, err := instance.Eval(ctx, queueLength)
				assert.NoError(collect, err)
				assert.Equal(collect, strconv.Itoa(idx+1), fmt.Sprint(answer...))
			}
		}, kindTimeout, shortTimeout)
	}

	require.NoError(t, cluster.CutOff(ctx, instance))

	next, err := cluster.WaitLeader(ctx, cluster.Others(instance))
	require.NoError(t, err)

	_, err = instance.Eval(ctx, "box.cfg({replication_synchro_timeout = 0.1})")
	require.NoError(t, err)

	err = <-errs[0]
	requireKind(t, err, driver.ErrOutcomeUnknown)
	requireRefusal(t, err, iproto.ER_SYNC_QUORUM_TIMEOUT)

	err = <-errs[1]
	requireKind(t, err, driver.ErrOutcomeUnknown)
	requireRefusal(t, err, iproto.ER_SYNC_ROLLBACK)

	require.Equal(t, []string{"/first", "/second"},
		stored(ctx, t, connectTo(ctx, t, next, tcstest.User), "/"))
}
