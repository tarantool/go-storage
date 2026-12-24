package connect

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/pool"

	tcsdriver "github.com/tarantool/go-storage/v2/driver/tcs"
	tarantoolkind "github.com/tarantool/go-storage/v2/internal/errkind/tarantool"
	"github.com/tarantool/go-storage/v2/internal/tcsleader"
)

func createTCSConnection(ctx context.Context, cfg Config) (tcsdriver.Client, CleanupFunc, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, nil, ErrNoEndpoint
	}

	err := validateSSLConfig(cfg.SSL)
	if err != nil {
		return nil, nil, err
	}

	instances := make([]pool.Instance, 0, len(cfg.Endpoints))

	for idx, addr := range cfg.Endpoints {
		addr = strings.TrimPrefix(addr, "http://")
		addr = strings.TrimPrefix(addr, "https://")

		instances = append(instances, pool.Instance{
			Name:   fmt.Sprintf("instance_%d", idx),
			Dialer: newDialerForAddress(cfg, addr),
			Opts:   tarantool.Opts{}, //nolint:exhaustruct
		})
	}

	if cfg.LeaderWait > 0 {
		return createTCSLeaderConnection(ctx, cfg, instances)
	}

	// Probe the connections to ensure that we have at least one working connection.
	//
	// Go-tarantool pool doesn't return connection failures, just logs it.
	// Check go-tarantool/v3@v3.0.0/pool/pool.go,
	// So we need to check it ourselves.
	err = probeTCSEndpoints(ctx, cfg, instances)
	if err != nil {
		return nil, nil, err
	}

	conn, connErr := pool.New(ctx, instances)
	if connErr != nil {
		return nil, nil, fmt.Errorf("%w: %w", errFailedTarantool, connErr)
	}

	wrapper := pool.NewConnectorAdapter(conn, pool.ModeRW)

	return wrapper, func() { _ = wrapper.Close() }, nil
}

// createTCSLeaderConnection connects to the instances with a client that follows
// the leader.
func createTCSLeaderConnection(
	ctx context.Context,
	cfg Config,
	instances []pool.Instance,
) (tcsdriver.Client, CleanupFunc, error) {
	members := make([]tcsleader.Instance, 0, len(instances))
	for idx, instance := range instances {
		members = append(members, tcsleader.Instance{Name: cfg.Endpoints[idx], Dialer: instance.Dialer})
	}

	client, err := tcsleader.New(ctx, members, tcsleader.Options{
		Wait:          cfg.LeaderWait,
		AnswerTimeout: cfg.dialTimeout(),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: failed to connect to %v: %w", errFailedTarantool, cfg.Endpoints, err)
	}

	return client, func() { _ = client.Close() }, nil
}

func probeTCSEndpoints(ctx context.Context, cfg Config, instances []pool.Instance) error {
	probeErrs := make([]error, 0, len(instances))

	for idx, inst := range instances {
		probeCtx, cancel := context.WithTimeout(ctx, cfg.dialTimeout())
		probeConn, err := tarantool.Connect(probeCtx, inst.Dialer, tarantool.Opts{ //nolint:exhaustruct
			Timeout: cfg.dialTimeout(),
		})

		cancel()

		if err == nil {
			_ = probeConn.Close()

			return nil
		}

		probeErrs = append(probeErrs, fmt.Errorf("%s: %w", cfg.Endpoints[idx], tarantoolkind.Mark(err, false)))
	}

	return fmt.Errorf("%w: failed to connect to %v: %w",
		errFailedTarantool, cfg.Endpoints, errors.Join(probeErrs...))
}
