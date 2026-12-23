package tcsleader

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

const (
	// askInterval is how often an instance is asked what it is, though nothing
	// was heard of a change.
	askInterval = time.Second
	// reconnectPause is the pause before the next attempt to connect.
	reconnectPause = 500 * time.Millisecond
	// closeEvents is enough for all the events of a connection that does not
	// reconnect.
	closeEvents = 8

	// The events that tell what an instance is. No rights are needed for them.
	statusEvent   = "box.status"
	electionEvent = "box.election"
	storageEvent  = "config.storage.info"

	// disconnected is the status of a config storage without a majority.
	disconnected = "disconnected"
)

var errConnectionLost = errors.New("the connection is lost")

// connection is a connection to an instance that does not reconnect.
type connection interface {
	Do(req tarantool.Request) tarantool.Future
	NewWatcher(key string, callback tarantool.WatchCallback) (tarantool.Watcher, error)
	Close() error
	// Lost returns the channel that is closed when the connection is.
	Lost() <-chan struct{}
}

type dialFunc func(ctx context.Context) (connection, error)

// member is an instance of the storage and what is known of it.
type member struct {
	name string
	dial dialFunc

	// The lock of the client guards the rest.

	// conn is the connection, nil if there is none.
	conn connection
	// heard says that the member has answered or failed at least once.
	heard bool
	// err is why there is no connection.
	err error
	// state is what the member has told last, maybe over an older connection.
	state memberState
	// answeredAt is the time of the last answer.
	answeredAt time.Time
}

// memberState is what an instance tells about itself.
type memberState struct {
	// known says that the instance has told whether it is read-only.
	known    bool
	readOnly bool
	// alone says that the config storage does not reach the majority.
	alone bool
	// term is the election term the instance knows.
	term uint64
}

func newMember(name string, dial dialFunc) *member {
	return &member{
		name:       name,
		dial:       dial,
		conn:       nil,
		heard:      false,
		err:        nil,
		state:      memberState{known: false, readOnly: false, alone: false, term: 0},
		answeredAt: time.Time{},
	}
}

// notLeader returns why the member is not the leader.
func (m *member) notLeader(latestTerm uint64) string {
	switch reason := m.state.notLeader(); {
	case !m.heard:
		return "it has not answered"
	case m.conn == nil:
		return m.err.Error()
	case reason != "":
		return reason
	case m.state.term < latestTerm:
		return fmt.Sprintf("it is the leader of the old term %d, the latest one is %d", m.state.term, latestTerm)
	default:
		return "it has not answered in time"
	}
}

// notLeader returns why an instance in this state is not the leader, or an empty
// string if it may be.
func (s memberState) notLeader() string {
	switch {
	case !s.known:
		return "it does not tell whether it is read-only"
	case s.readOnly:
		return "it is read-only"
	case s.alone:
		return "it does not reach the majority"
	default:
		return ""
	}
}

// keep keeps a connection to the member until the client is closed.
func (c *Client) keep(member *member) {
	for c.ctx.Err() == nil {
		err := c.serve(member)

		c.mu.Lock()
		member.conn, member.err, member.heard = nil, err, true

		c.announce()
		c.mu.Unlock()

		pause(c.ctx, reconnectPause)
	}
}

// serve connects to the member and learns what it is until the connection fails.
func (c *Client) serve(member *member) error {
	ctx, cancel := context.WithTimeout(c.ctx, c.options.AnswerTimeout)
	defer cancel()

	conn, err := member.dial(ctx)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	state, err := readState(ctx, conn)
	if err != nil {
		return err
	}

	c.mu.Lock()
	member.conn, member.err, member.heard = conn, nil, true
	member.state, member.answeredAt = state, time.Now()

	c.announce()
	c.mu.Unlock()

	news := make(chan struct{}, 1)

	for _, key := range []string{statusEvent, electionEvent, storageEvent} {
		// The events come one by one, so they only say that it is time to ask.
		watcher, err := conn.NewWatcher(key, func(tarantool.WatchEvent) {
			select {
			case news <- struct{}{}:
			default:
			}
		})
		if err != nil {
			return fmt.Errorf("failed to watch %s: %w", key, err)
		}

		// It is run after the connection is closed.
		defer watcher.Unregister()
	}

	defer func() { _ = conn.Close() }()

	ticker := time.NewTicker(askInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return ErrClosed
		case <-conn.Lost():
			return errConnectionLost
		case <-news:
		case <-ticker.C:
		}

		err := c.check(member, conn)
		if err != nil {
			return err
		}
	}
}

// check asks the member what it is.
func (c *Client) check(member *member, conn connection) error {
	ctx, cancel := context.WithTimeout(c.ctx, c.options.AnswerTimeout)
	defer cancel()

	state, err := readState(ctx, conn)
	if err != nil {
		return err
	}

	c.learn(member, conn, state)

	return nil
}

// readState asks the instance what it is, in one round trip.
func readState(ctx context.Context, conn connection) (memberState, error) {
	var (
		status struct {
			ReadOnly *bool `msgpack:"is_ro"`
		}
		election struct {
			Term uint64 `msgpack:"term"`
		}
		// The versions without this event check the majority on a request.
		storage struct {
			Status string `msgpack:"status"`
		}
	)

	reads := []func() error{
		readEvent(ctx, conn, statusEvent, &status),
		readEvent(ctx, conn, electionEvent, &election),
		readEvent(ctx, conn, storageEvent, &storage),
	}

	for _, read := range reads {
		err := read()
		if err != nil {
			return memberState{known: false, readOnly: false, alone: false, term: 0}, err
		}
	}

	return memberState{
		known:    status.ReadOnly != nil,
		readOnly: status.ReadOnly != nil && *status.ReadOnly,
		alone:    storage.Status == disconnected,
		term:     election.Term,
	}, nil
}

// readEvent requests the value of the event and returns the function that waits
// for it. The value is left as it is if the event has none.
func readEvent[T any](ctx context.Context, conn connection, key string, value *T) func() error {
	future := conn.Do(tarantool.NewWatchOnceRequest(key).Context(ctx))

	return func() error {
		var values []T

		err := future.GetTyped(&values)
		if err != nil {
			return fmt.Errorf("failed to read the event %s: %w", key, err)
		}

		if len(values) > 0 {
			*value = values[0]
		}

		return nil
	}
}

// netConnection is a connection of go-tarantool.
type netConnection struct {
	*tarantool.Connection

	lost chan struct{}
}

// Lost implements connection.
func (c *netConnection) Lost() <-chan struct{} {
	return c.lost
}

// dialerOf returns the function that connects with the dialer.
func dialerOf(dialer tarantool.Dialer) dialFunc {
	return func(ctx context.Context) (connection, error) {
		events := make(chan tarantool.ConnEvent, closeEvents)

		conn, err := tarantool.Connect(ctx, dialer, tarantool.Opts{ //nolint:exhaustruct
			SkipSchema: true,
			Notify:     events,
		})
		if err != nil {
			return nil, err //nolint:wrapcheck // The client adds the name of the instance.
		}

		lost := make(chan struct{})

		go func() {
			for event := range events {
				if event.Kind == tarantool.Closed {
					close(lost)

					return
				}
			}
		}()

		return &netConnection{Connection: conn, lost: lost}, nil
	}
}
