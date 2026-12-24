package tcsleader //nolint:testpackage // The model takes the place of the network.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/driver/tcs"
	"github.com/tarantool/go-storage/v2/operation"
)

func write(ctx context.Context, client *Client, key string) error {
	_, err := tcs.New(client).Execute(ctx, nil,
		[]operation.Operation{operation.Put([]byte(key), []byte("value"))}, nil)

	return err
}

// run runs the test with a storage and a client that is connected to it.
func run(t *testing.T, test func(ctx context.Context, t *testing.T, storage *model, client *Client)) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		t.Helper()

		storage := newModel()
		client := storage.connect(t)

		defer func() {
			_ = client.Close()

			storage.heal(0)
			storage.servers.Wait()
		}()

		test(context.Background(), t, storage, client)
	})
}

// settle lets everybody learn what has happened. The time is not a real one.
func settle() {
	time.Sleep(10 * modelLatency)
	synctest.Wait()
}

func TestClient_Do_Leader(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		require.NoError(t, write(ctx, client, "/first"))

		storage.elect(2)
		settle()

		require.NoError(t, write(ctx, client, "/second"))
		require.Equal(t, map[string][]int{"/first": {0}, "/second": {2}}, storage.sentTo)
	})
}

// TestClient_Do_StaleLeader has two writable instances. The first one does not
// know that it was replaced.
func TestClient_Do_StaleLeader(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		storage.change(func() {
			storage.term++
			for _, node := range storage.nodes[1:] {
				node.term, node.readOnly = storage.term, node.idx != 1
			}
		})
		settle()
		require.False(t, storage.nodes[0].readOnly)

		require.NoError(t, write(ctx, client, "/key"))
		require.Equal(t, []int{1}, storage.sentTo["/key"])

		// The new leader is away, but its term is not forgotten.
		storage.kill(1)
		settle()

		err := write(ctx, client, "/another")
		require.ErrorIs(t, err, driver.ErrNotLeader)
		require.ErrorContains(t, err, "node-0: it is the leader of the old term 1, the latest one is 2")
		require.Empty(t, storage.sentTo["/another"])
	})
}

// TestClient_Do_FrozenLeader checks that a write after a silence is not sent to a
// leader that does not answer: its outcome would be unknown.
func TestClient_Do_FrozenLeader(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		time.Sleep(2 * freshFor)
		storage.freeze(0)

		go func() {
			time.Sleep(3 * time.Second)
			storage.elect(1)
		}()

		start := time.Now()

		require.NoError(t, write(ctx, client, "/key"))
		require.Equal(t, []int{1}, storage.sentTo["/key"])
		require.Less(t, time.Since(start), 4*time.Second)
	})
}

func TestClient_Do_Refused(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		storage.change(func() { storage.nodes[0].refusals = 3 })

		require.NoError(t, write(ctx, client, "/key"))
		require.Equal(t, []int{0, 0, 0, 0}, storage.sentTo["/key"])
		require.Equal(t, 1, storage.applied["/key"])

		// The time is over before the refusals are.
		storage.change(func() { storage.nodes[0].refusals = 1000 })

		start := time.Now()
		err := write(ctx, client, "/refused")
		require.ErrorIs(t, err, driver.ErrNotLeader)
		require.NotErrorIs(t, err, driver.ErrOutcomeUnknown)
		require.Less(t, time.Since(start), modelWait+time.Second)
		require.Zero(t, storage.applied["/refused"])

		// The native error of the last attempt is there.
		var refusal tarantool.ServerError

		require.ErrorAs(t, err, &refusal)
	})
}

// TestClient_Do_Unknown loses the leader while it works on a write.
func TestClient_Do_Unknown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		lose func(storage *model)
	}{
		{"killed", func(storage *model) { storage.kill(0) }},
		{"frozen", func(storage *model) { storage.freeze(0) }},
		{"no answer though another is elected", func(storage *model) {
			storage.change(func() {
				storage.term++
				for _, node := range storage.nodes[1:] {
					node.term, node.readOnly = storage.term, node.idx != 1
				}
			})
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
				t.Helper()

				storage.change(func() { storage.nodes[0].mute = true })

				go func() {
					time.Sleep(10 * modelLatency)
					tt.lose(storage)
				}()

				start := time.Now()
				err := write(ctx, client, "/key")
				require.ErrorIs(t, err, driver.ErrOutcomeUnknown)
				require.NotErrorIs(t, err, driver.ErrNotLeader)
				require.Equal(t, []int{0}, storage.sentTo["/key"], "the write must not be repeated")
				require.Less(t, time.Since(start), answerGrace+time.Second)
			})
		})
	}
}

// TestClient_Do_LostConnection breaks the connection before the write. The write
// is not sent then, so it is safe to send it over the next one.
func TestClient_Do_LostConnection(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		storage.change(func() { storage.nodes[0].dropConnections() })

		require.NoError(t, write(ctx, client, "/key"))
		require.Equal(t, 1, storage.applied["/key"])
	})
}

func TestClient_Do_Context(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		for idx := range storage.nodes {
			storage.kill(idx)
		}

		settle()

		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()

		start := time.Now()
		err := write(short, client, "/key")
		require.ErrorIs(t, err, driver.ErrNotLeader)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, driver.ErrOutcomeUnknown)
		require.Equal(t, time.Second, time.Since(start))

		// Without one, the time to wait is up to the client.
		start = time.Now()
		err = write(ctx, client, "/key")
		require.ErrorIs(t, err, driver.ErrNotLeader)
		require.ErrorContains(t, err, "node-2: ")
		require.Equal(t, modelWait, time.Since(start))
	})
}

func TestClient_NewWatcher(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		events := 0

		//nolint:contextcheck // The interface of go-tarantool has no context.
		watcher, err := client.NewWatcher("config.storage:/key", func(tarantool.WatchEvent) { events++ })
		require.NoError(t, err)
		settle()
		require.Equal(t, 1, events, "the first event comes at once")

		require.NoError(t, write(ctx, client, "/key"))
		settle()
		require.Equal(t, 2, events)

		// The change may be missed between the leaders, so there is an event.
		storage.kill(0)
		time.Sleep(time.Second)
		storage.elect(1)
		settle()
		require.Equal(t, 3, events)

		require.NoError(t, write(ctx, client, "/key"))
		settle()
		require.Equal(t, 4, events)

		watcher.Unregister()
		require.NoError(t, write(ctx, client, "/key"))
		settle()
		require.Equal(t, 4, events)
	})
}

func TestClient_Close(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		storage.change(func() { storage.nodes[0].mute = true })

		result := make(chan error, 1)

		go func() { result <- write(ctx, client, "/unanswered") }()

		time.Sleep(10 * modelLatency)
		require.NoError(t, client.Close())
		require.ErrorIs(t, <-result, driver.ErrOutcomeUnknown)

		require.ErrorIs(t, write(ctx, client, "/key"), ErrClosed)
		require.Empty(t, storage.sentTo["/key"])

		//nolint:contextcheck // The interface of go-tarantool has no context.
		_, err := client.NewWatcher("config.storage:/key", func(tarantool.WatchEvent) {})
		require.ErrorIs(t, err, ErrClosed)
	})
}

// TestClient_Close_Waiting closes a client while a write waits for a leader.
func TestClient_Close_Waiting(t *testing.T) {
	t.Parallel()

	run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
		t.Helper()

		for idx := range storage.nodes {
			storage.kill(idx)
		}

		result := make(chan error, 1)

		go func() { result <- write(ctx, client, "/key") }()

		// All the members wait for the next attempt to connect, and the write
		// for a change.
		time.Sleep(2 * retryPause)

		start := time.Now()

		require.NoError(t, client.Close())
		require.ErrorIs(t, <-result, ErrClosed)
		require.Zero(t, time.Since(start))
	})
}

func TestNew_Unreachable(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storage := newModel()

		for idx := range storage.nodes {
			storage.kill(idx)
		}

		start := time.Now()
		_, err := storage.tryConnect(context.Background())
		require.ErrorIs(t, err, errModelRefused)
		require.Less(t, time.Since(start), modelAnswer, "there is nobody to wait for")

		// One that answers is enough to wait for the election.
		storage.restart(0)

		start = time.Now()
		_, err = storage.tryConnect(context.Background())
		require.ErrorIs(t, err, driver.ErrNotLeader)
		require.Equal(t, modelWait, time.Since(start))
	})
}

// FuzzClient_Do_Elections writes all the time while instances are elected,
// frozen, killed, cut off and brought back at random. What the client says about
// a write has to be true, and none may be carried out twice.
func FuzzClient_Do_Elections(f *testing.F) {
	const (
		seeds   = 5
		steps   = 40
		writers = 3
	)

	for seed := range uint64(seeds) {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, seed uint64) {
		run(t, func(ctx context.Context, t *testing.T, storage *model, client *Client) {
			t.Helper()

			var (
				random    = rand.New(rand.NewPCG(seed, 0)) //nolint:gosec
				adoptions = rand.New(rand.NewPCG(seed, 1)) //nolint:gosec
				stop      = make(chan struct{})
				writing   sync.WaitGroup
				outcomes  sync.Map
			)

			storage.change(func() {
				storage.adopt = func() bool { return adoptions.IntN(2) == 0 }
			})

			for writer := range writers {
				writing.Go(func() {
					for number := 0; ; number++ {
						select {
						case <-stop:
							return
						case <-time.After(20 * time.Millisecond):
						}

						key := fmt.Sprintf("/%d/%d", writer, number)
						outcomes.Store(key, write(ctx, client, key))
					}
				})
			}

			for range steps {
				step(storage, random)
				time.Sleep(time.Duration(random.IntN(1500)) * time.Millisecond)
			}

			storage.heal(random.IntN(len(storage.nodes)))
			// The connections to the instances that were away are made again.
			time.Sleep(2 * (reconnectPause + modelAnswer))

			start := time.Now()

			require.NoError(t, write(ctx, client, "/healed"))
			require.Less(t, time.Since(start), time.Second)

			close(stop)
			writing.Wait()

			outcomes.Range(func(key, outcome any) bool {
				err, _ := outcome.(error)
				checkOutcome(t, fmt.Sprint(key), storage.appliedTimes(fmt.Sprint(key)), err)

				return true
			})
		})
	})
}

// checkOutcome checks what the client has said about a write.
func checkOutcome(t *testing.T, key string, applied int, err error) {
	t.Helper()

	switch {
	case err == nil:
		assert.Equal(t, 1, applied, "%s is stored", key)
	case errors.Is(err, driver.ErrOutcomeUnknown):
		assert.LessOrEqual(t, applied, 1, "%s is unknown", key)
	case errors.Is(err, driver.ErrNotLeader):
		assert.Zero(t, applied, "%s is refused", key)
	default:
		assert.NoError(t, err)
	}
}

// step does something to an instance.
func step(storage *model, random *rand.Rand) {
	idx := random.IntN(len(storage.nodes))

	switch random.IntN(9) {
	case 0, 1, 2:
		storage.elect(idx)
	case 3:
		storage.freeze(idx)
	case 4:
		storage.thaw(idx)
	case 5:
		storage.kill(idx)
	case 6:
		storage.restart(idx)
	case 7:
		// It is cut off from the others and does not know it yet, or it knows
		// and tells it.
		storage.change(func() { storage.nodes[idx].alone = !storage.nodes[idx].alone })
	default:
		storage.change(func() {
			storage.nodes[idx].dropConnections()

			storage.nodes[idx].refusals = random.IntN(3)
		})
	}
}
