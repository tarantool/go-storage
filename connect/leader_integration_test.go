//go:build integration

package connect_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/connect"
	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/internal/tcstest"
	"github.com/tarantool/go-storage/v2/locker"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
)

const (
	leaderTestTimeout = 100 * time.Second
	leaderWait        = 30 * time.Second
	leaderPoll        = 50 * time.Millisecond
	leaderWriters     = 4
	// writesBetween is how many writes have to succeed before and after a change.
	writesBetween = 50
)

func startLeaderCluster(t *testing.T) (context.Context, *tcstest.Cluster, *tcstest.Instance) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping integration tests in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), leaderTestTimeout)
	t.Cleanup(cancel)

	cluster, err := tcstest.Start(ctx, 3)
	if errors.Is(err, tcstest.ErrNotSupported) {
		t.Skip("TCS is unsupported or Tarantool isn't found")
	}

	require.NoError(t, err)
	t.Cleanup(cluster.Stop)

	leader, err := cluster.WaitReady(ctx)
	require.NoError(t, err)

	return ctx, cluster, leader
}

func connectWithLeaderWait(
	ctx context.Context,
	t *testing.T,
	instances []*tcstest.Instance,
	wait time.Duration,
) (storage.Storage, error) {
	t.Helper()

	endpoints := make([]string, 0, len(instances))
	for _, instance := range instances {
		endpoints = append(endpoints, instance.Address)
	}

	stor, cleanup, err := connect.NewTCSStorage(ctx, connect.Config{ //nolint:exhaustruct
		Endpoints:   endpoints,
		Username:    tcstest.User,
		Password:    tcstest.Password,
		DialTimeout: time.Second,
		LeaderWait:  wait,
	})
	if err != nil {
		return nil, err
	}

	t.Cleanup(cleanup)

	return stor, nil
}

// writer writes new keys all the time. A transaction that is carried out twice is
// seen: the key is there already the second time.
type writer struct {
	prefix  string
	stored  atomic.Int64
	unknown atomic.Int64
	// outcomes are the errors by the key, nil for the keys that are stored.
	outcomes map[string]error
}

func (w *writer) run(ctx context.Context, t *testing.T, stor storage.Storage, stop <-chan struct{}) {
	t.Helper()

	for number := 0; ; number++ {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		default:
		}

		key := fmt.Sprintf("%s%d", w.prefix, number)

		response, err := stor.Tx(ctx).
			If(predicate.VersionEqual([]byte(key), 0)).
			Then(operation.Put([]byte(key), []byte("value"))).
			Commit()

		w.outcomes[key] = err

		switch {
		case err == nil:
			assert.True(t, response.Succeeded, "%s was written twice", key)
			w.stored.Add(1)
		case errors.Is(err, driver.ErrOutcomeUnknown):
			w.unknown.Add(1)
		default:
			assert.NoError(t, err)
		}
	}
}

//nolint:paralleltest // Not parallel, as the tests of the package.
func TestNewTCSStorage_LeaderWait(t *testing.T) {
	tests := []struct {
		name string
		// change makes another instance the leader, and undo mends the storage.
		change func(ctx context.Context, cluster *tcstest.Cluster, leader *tcstest.Instance) error
		undo   func(ctx context.Context, cluster *tcstest.Cluster, leader *tcstest.Instance) error
	}{
		{
			name: "demoted",
			change: func(ctx context.Context, cluster *tcstest.Cluster, leader *tcstest.Instance) error {
				for {
					// It fails if somebody else is elected at this time.
					_, _ = cluster.Others(leader)[0].Eval(ctx, "box.ctl.promote()")

					readOnly, err := leader.Eval(ctx, "return box.info.ro")
					if err != nil || len(readOnly) == 1 && readOnly[0] == true {
						return err
					}
				}
			},
			undo: func(context.Context, *tcstest.Cluster, *tcstest.Instance) error { return nil },
		},
		{
			name: "killed",
			change: func(_ context.Context, _ *tcstest.Cluster, leader *tcstest.Instance) error {
				leader.Kill()

				return nil
			},
			undo: func(_ context.Context, _ *tcstest.Cluster, leader *tcstest.Instance) error {
				return leader.Start()
			},
		},
		{
			name: "frozen",
			change: func(_ context.Context, _ *tcstest.Cluster, leader *tcstest.Instance) error {
				return leader.Freeze()
			},
			undo: func(_ context.Context, _ *tcstest.Cluster, leader *tcstest.Instance) error {
				return leader.Thaw()
			},
		},
		{
			name: "cut off and still writable",
			change: func(ctx context.Context, cluster *tcstest.Cluster, leader *tcstest.Instance) error {
				_, err := leader.Eval(ctx, "box.cfg({election_fencing_mode = 'off'})")
				if err != nil {
					return err
				}

				return cluster.CutOff(ctx, leader)
			},
			// It stays cut off, with two writable instances until the end.
			undo: func(ctx context.Context, _ *tcstest.Cluster, leader *tcstest.Instance) error {
				readOnly, err := leader.Eval(ctx, "return box.info.ro")
				if err != nil {
					return err
				}

				if len(readOnly) != 1 || readOnly[0] != false {
					return errors.New("the old leader is not writable, the test checks nothing")
				}

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cluster, leader := startLeaderCluster(t)

			stor, err := connectWithLeaderWait(ctx, t, cluster.Instances, leaderWait)
			require.NoError(t, err)

			lock, err := stor.NewLocker(ctx, "/lock", locker.WithTTL(time.Minute))
			require.NoError(t, err)
			require.NoError(t, lock.Lock(ctx))

			events := stor.Watch(ctx, []byte("/watched"))

			var (
				writers [leaderWriters]*writer
				stop    = make(chan struct{})
				done    = make(chan struct{}, leaderWriters)
			)

			for idx := range writers {
				writers[idx] = &writer{ //nolint:exhaustruct
					prefix:   fmt.Sprintf("/writer-%d/", idx),
					outcomes: map[string]error{},
				}

				go func() {
					writers[idx].run(ctx, t, stor, stop)

					done <- struct{}{}
				}()
			}

			written := func() int64 {
				var sum int64
				for _, writer := range writers {
					sum += writer.stored.Load()
				}

				return sum
			}
			waitWritten := func(count int64) {
				require.Eventually(t, func() bool { return written() >= count }, leaderTestTimeout, leaderPoll)
			}

			waitWritten(writesBetween)
			require.NoError(t, tt.change(ctx, cluster, leader))

			_, err = cluster.WaitLeader(ctx, cluster.Others(leader))
			require.NoError(t, err)
			waitWritten(written() + writesBetween)

			// The watch goes on. A watch gets one event more when it begins on
			// another instance, so the first ones may be older than the writes.
			for range 4 {
				_, err = stor.Tx(ctx).Then(operation.Put([]byte("/watched"), []byte("value"))).Commit()
				require.NoError(t, err)

				select {
				case event := <-events:
					require.Equal(t, "/watched", string(event.Key))
				case <-ctx.Done():
					require.Fail(t, "no event after the change of the leader")
				}
			}

			require.NoError(t, tt.undo(ctx, cluster, leader))
			waitWritten(written() + writesBetween)
			close(stop)

			for range writers {
				<-done
			}

			// The lock is still there, and can be released.
			other, err := stor.NewLocker(ctx, "/lock")
			require.NoError(t, err)
			require.ErrorIs(t, other.TryLock(ctx), locker.ErrLocked)
			require.NoError(t, lock.Unlock(ctx))
			require.NoError(t, other.TryLock(ctx))

			for _, writer := range writers {
				checkOutcomes(ctx, t, stor, writer)
				t.Logf("%s: %d stored, %d unknown", writer.prefix, writer.stored.Load(), writer.unknown.Load())
			}
		})
	}
}

// checkOutcomes checks that the storage has what the writer was told.
func checkOutcomes(ctx context.Context, t *testing.T, stor storage.Storage, writer *writer) {
	t.Helper()

	values, err := stor.Range(ctx, storage.WithPrefix(writer.prefix))
	require.NoError(t, err)

	found := make(map[string]bool, len(values))
	for _, value := range values {
		found[string(value.Key)] = true
	}

	for key, outcome := range writer.outcomes {
		if outcome == nil {
			require.True(t, found[key], "%s is lost", key)
		}
	}
}

//nolint:paralleltest // Not parallel, as the tests of the package.
func TestNewTCSStorage_LeaderWait_NoLeader(t *testing.T) {
	ctx, cluster, leader := startLeaderCluster(t)

	const short = time.Second

	// The leader is not among the endpoints.
	start := time.Now()
	_, err := connectWithLeaderWait(ctx, t, cluster.Others(leader), short)
	require.ErrorIs(t, err, driver.ErrNotLeader)
	require.ErrorContains(t, err, cluster.Others(leader)[0].Address+": it is read-only")
	require.GreaterOrEqual(t, time.Since(start), short)

	// To find the leader no rights are needed, and nothing hides that they are not
	// there.
	nobody, cleanup, err := connect.NewTCSStorage(ctx, connect.Config{ //nolint:exhaustruct
		Endpoints:  cluster.Endpoints(),
		Username:   tcstest.UserWithoutRights,
		Password:   tcstest.Password,
		LeaderWait: leaderWait,
	})
	require.NoError(t, err)

	defer cleanup()

	require.ErrorIs(t, put(ctx, nobody, "/key"), driver.ErrPermissionDenied)

	stor, err := connectWithLeaderWait(ctx, t, cluster.Instances, short)
	require.NoError(t, err)

	// One of three instances is left, and no leader can be elected.
	for _, follower := range cluster.Others(leader) {
		follower.Kill()
	}

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		answer, err := leader.Eval(ctx, "return box.info.ro")
		assert.NoError(collect, err)
		assert.Equal(collect, []any{true}, answer)
	}, leaderTestTimeout, leaderPoll)

	_, err = stor.Tx(ctx).Then(operation.Put([]byte("/key"), []byte("value"))).Commit()
	require.ErrorIs(t, err, driver.ErrNotLeader)
	require.NotErrorIs(t, err, driver.ErrOutcomeUnknown)

	// Nobody is left, and it is known at once.
	leader.Kill()

	start = time.Now()
	_, err = connectWithLeaderWait(ctx, t, cluster.Instances, leaderWait)
	require.Error(t, err)
	require.Less(t, time.Since(start), leaderWait)

	for _, instance := range cluster.Instances {
		require.NoError(t, instance.Start())
	}

	_, err = cluster.WaitReady(ctx)
	require.NoError(t, err)

	// The storage works again.
	stor, err = connectWithLeaderWait(ctx, t, cluster.Instances, leaderWait)
	require.NoError(t, err)

	response, err := stor.Tx(ctx).
		If(predicate.VersionEqual([]byte("/key"), 0)).
		Then(operation.Put([]byte("/key"), []byte("value"))).
		Commit()
	require.NoError(t, err)
	require.True(t, response.Succeeded, "the refused write was carried out")
}

//nolint:paralleltest // Not parallel, as the tests of the package.
func TestNewTCSStorage_LeaderWait_InvalidCredentials(t *testing.T) {
	if !haveTCS {
		t.Skip("TCS is unsupported or Tarantool isn't found")
	}

	start := time.Now()
	_, _, err := connect.NewTCSStorage(context.Background(), connect.Config{ //nolint:exhaustruct
		Endpoints:  tcsEndpoints,
		Username:   "invalid_user",
		Password:   "invalid_pass",
		LeaderWait: leaderWait,
	})
	require.ErrorIs(t, err, driver.ErrUnauthenticated)
	require.Less(t, time.Since(start), leaderWait, "there is nothing to wait for")
}
