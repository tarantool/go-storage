//go:build integration

//nolint:paralleltest
package connect_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	etcdclient "go.etcd.io/etcd/client/v3"

	"github.com/tarantool/go-storage/v2"
	"github.com/tarantool/go-storage/v2/connect"
	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/operation"
	etcdtest "github.com/tarantool/go-storage/v2/test_helpers/etcd"
)

const (
	kindTimeout = 60 * time.Second
	// shortTimeout is for a request that is to get no answer.
	shortTimeout = 300 * time.Millisecond
)

func put(ctx context.Context, stor storage.Storage, key string) error {
	_, err := stor.Tx(ctx).Then(operation.Put([]byte(key), []byte("value"))).Commit()

	return err
}

func TestNewEtcdStorage_ErrorKinds_Accounts(t *testing.T) {
	cfg := createEtcdAuthTestConfig(t)

	ctx, cancel := context.WithTimeout(context.Background(), kindTimeout)
	defer cancel()

	stor, cleanup, err := connect.NewEtcdStorage(ctx, cfg)
	require.NoError(t, err)

	defer cleanup()

	require.NoError(t, put(ctx, stor, "/prefix/key"))

	err = put(ctx, stor, "/other")
	require.ErrorIs(t, err, driver.ErrPermissionDenied)
	require.ErrorIs(t, err, rpctypes.ErrPermissionDenied)

	cfg.Username, cfg.Password = "", ""

	_, _, err = connect.NewEtcdStorage(ctx, cfg)
	require.ErrorIs(t, err, driver.ErrUnauthenticated)
	require.ErrorIs(t, err, rpctypes.ErrUserEmpty)
}

func TestNewEtcdStorage_ErrorKinds_NoLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration tests in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), kindTimeout)
	defer cancel()

	cluster := etcdtest.New(t, etcdtest.ClusterConfig{Size: 1}) //nolint:exhaustruct

	stor, cleanup, err := connect.NewEtcdStorage(ctx, connect.Config{ //nolint:exhaustruct
		Endpoints: cluster.EndpointsGRPC(),
	})
	require.NoError(t, err)

	defer cleanup()

	client, err := etcdclient.New(etcdclient.Config{Endpoints: cluster.EndpointsGRPC()}) //nolint:exhaustruct
	require.NoError(t, err)

	defer func() { _ = client.Close() }()

	// The second member never comes, so there is no majority any more.
	_, err = client.MemberAdd(ctx, []string{"http://127.0.0.1:1"})
	require.NoError(t, err)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		short, cancel := context.WithTimeout(etcdclient.WithRequireLeader(ctx), shortTimeout)
		defer cancel()

		err := put(short, stor, "/key")
		assert.ErrorIs(collect, err, driver.ErrNotLeader)
		assert.ErrorIs(collect, err, rpctypes.ErrNoLeader)
		assert.NotErrorIs(collect, err, driver.ErrOutcomeUnknown)
	}, kindTimeout, shortTimeout)

	// Without the requirement etcd waits for a leader.
	short, cancel := context.WithTimeout(ctx, shortTimeout)
	defer cancel()

	err = put(short, stor, "/key")
	require.ErrorIs(t, err, driver.ErrOutcomeUnknown)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// A read has no outcome.
	short, cancel = context.WithTimeout(ctx, shortTimeout)
	defer cancel()

	_, err = stor.Range(short, storage.WithPrefix("/"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, driver.ErrOutcomeUnknown)
}
