// Package tcsleader has a client of a Tarantool config storage of some instances
// that finds the leader of the storage and goes on while the leader changes.
//
// Only the leader of a config storage takes writes, and the others do not
// forward them to it. The client keeps a connection to each of the instances and
// asks what they are. The leader is the instance that takes writes, reaches the
// majority and has the latest election term of all. An instance that takes writes
// in an older term is a leader that was replaced and does not know it yet.
package tcsleader

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/tarantool/go-storage/v2/driver"
	tarantoolkind "github.com/tarantool/go-storage/v2/internal/errkind/tarantool"
)

const (
	// freshFor is how long an answer of the leader counts as a sign of life. A
	// request after a longer silence is sent only when the leader has answered
	// again, as the outcome of a write sent to a dead one would be unknown.
	freshFor = 100 * time.Millisecond
	// retryPause is the pause before a refused request is repeated.
	retryPause = 100 * time.Millisecond
	// answerGrace is how long an answer of a leader is waited for after another
	// one was elected. It may never come.
	answerGrace = 5 * time.Second
)

var (
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("the client of the config storage is closed")

	errNoMembers = errors.New("no instances of the config storage are given")
)

// Instance is an instance of the config storage to connect to.
type Instance struct {
	// Name is for the messages.
	Name string
	// Dialer connects to the instance.
	Dialer tarantool.Dialer
}

// Options are the settings of a client.
type Options struct {
	// Wait is how long a request may wait for a leader, all its attempts
	// included. The time the leader needs to answer does not count.
	Wait time.Duration
	// AnswerTimeout is how long an instance may take to connect and to tell what
	// it is, before it is taken for a dead one.
	AnswerTimeout time.Duration
}

// Client is a client of a config storage that sends the requests to its leader.
// It implements the Client interface of driver/tcs.
type Client struct {
	options Options

	ctx     context.Context //nolint:containedctx // The life of the client.
	cancel  context.CancelFunc
	workers sync.WaitGroup

	members []*member

	mu sync.Mutex
	// changed is closed and replaced when anything known of a member changes.
	changed chan struct{}
}

// New returns a client that is connected to the leader. It fails if there is
// none in time, or at once if no instance can be connected to.
func New(ctx context.Context, instances []Instance, options Options) (*Client, error) {
	members := make([]*member, 0, len(instances))
	for _, instance := range instances {
		members = append(members, newMember(instance.Name, dialerOf(instance.Dialer)))
	}

	return start(ctx, members, options)
}

func start(ctx context.Context, members []*member, options Options) (*Client, error) {
	if len(members) == 0 {
		return nil, errNoMembers
	}

	// The context of the caller is for the start only.
	life, cancel := context.WithCancel(context.Background())

	client := &Client{
		options: options,
		ctx:     life,
		cancel:  cancel,
		workers: sync.WaitGroup{},
		members: members,
		mu:      sync.Mutex{},
		changed: make(chan struct{}),
	}

	for _, member := range members {
		client.workers.Go(func() { client.keep(member) }) //nolint:contextcheck // It outlives the start.
	}

	waitCtx, stop := context.WithTimeout(ctx, options.Wait)
	defer stop()

	_, err := client.leader(waitCtx, true)
	if err != nil {
		_ = client.Close()

		return nil, err
	}

	return client, nil
}

// Close closes all the connections. The requests that are not answered yet end
// with an error.
func (c *Client) Close() error {
	c.cancel()

	// The requests that wait for a leader learn that there will be none.
	c.mu.Lock()
	c.announce()
	c.mu.Unlock()

	c.workers.Wait()

	return nil
}

// Do sends the request to the leader and waits for the answer, so the future it
// returns is a finished one.
//
// It waits for a leader if there is none. It sends the request again only if the
// instance has refused it as it is not the leader, or if the request was not sent
// at all. After any other error the request may have been carried out.
func (c *Client) Do(req tarantool.Request) tarantool.Future {
	parent := req.Ctx()
	if parent == nil {
		parent = context.Background()
	}

	ctx, cancel := context.WithTimeout(parent, c.options.Wait)
	defer cancel()

	// refusal is the error of the last attempt.
	var refusal error

	for {
		conn, err := c.leader(ctx, false)
		if err != nil {
			return tarantool.NewFutureWithErr(req, withRefusal(err, refusal))
		}

		tracked := &trackedRequest{Request: req, sent: atomic.Bool{}}
		future := conn.Do(tracked)

		err = c.await(future, conn)

		switch {
		case err == nil:
			return future
		case tracked.sent.Load() && !isNotLeader(err):
			return tarantool.NewFutureWithErr(req, err)
		}

		refusal = err

		c.distrust(conn)
		pause(ctx, retryPause)
	}
}

// NewWatcher watches the key on the leader. If the leader changes, the watcher
// moves to the new one. It gets an event there at once, even if nothing has
// changed, so no change is lost.
func (c *Client) NewWatcher(key string, callback tarantool.WatchCallback) (tarantool.Watcher, error) {
	if c.ctx.Err() != nil {
		return nil, ErrClosed
	}

	ctx, cancel := context.WithCancel(c.ctx)
	moving := &movingWatcher{cancel: cancel, done: make(chan struct{})}

	go func() {
		defer close(moving.done)

		c.watch(ctx, key, callback)
	}()

	return moving, nil
}

// watch keeps the callback registered on the leader until the context ends.
func (c *Client) watch(ctx context.Context, key string, callback tarantool.WatchCallback) {
	for ctx.Err() == nil {
		conn, changed := c.current()
		if conn == nil {
			waitFor(ctx, changed)

			continue
		}

		watcher, err := conn.NewWatcher(key, callback)
		if err != nil {
			// The connection is broken, or it is a server without watchers.
			pause(ctx, retryPause)

			continue
		}

		for ctx.Err() == nil {
			serves, changed := c.serves(conn)
			if !serves {
				break
			}

			waitFor(ctx, changed)
		}

		// No callback runs after this.
		watcher.Unregister()
	}
}

// serves reports whether the connection is alive and no other one is that of a
// leader, and returns the channel that is closed when this may be different.
func (c *Client) serves(conn connection) (bool, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	leader := c.choose()
	if leader != nil {
		return leader.conn == conn, c.changed
	}

	isAlive := slices.ContainsFunc(c.members, func(member *member) bool { return member.conn == conn })

	return isAlive, c.changed
}

// current returns the connection to the leader, or nil if there is none now, and
// the channel that is closed when this may be different.
func (c *Client) current() (connection, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	leader := c.choose()
	if leader == nil {
		return nil, c.changed
	}

	return leader.conn, c.changed
}

// leader waits for a leader that is alive. At the start it does not wait if no
// instance can be connected to.
func (c *Client) leader(ctx context.Context, atStart bool) (connection, error) {
	for {
		c.mu.Lock()
		leader, changed := c.choose(), c.changed
		unreachable := atStart && c.unreachable()

		var (
			conn  connection
			fresh bool
		)

		if leader != nil {
			conn, fresh = leader.conn, time.Since(leader.answeredAt) < freshFor
		}

		c.mu.Unlock()

		switch {
		case c.ctx.Err() != nil:
			return nil, ErrClosed
		case ctx.Err() != nil:
			return nil, c.noLeader(ctx.Err())
		case unreachable:
			return nil, c.connectError()
		case leader == nil:
			waitFor(ctx, changed)
		case fresh:
			return conn, nil
		default:
			c.ask(ctx, leader, conn, changed)
		}
	}
}

// ask asks the member what it is, and gives up when anything else changes.
func (c *Client) ask(ctx context.Context, asked *member, conn connection, changed <-chan struct{}) {
	askCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stop := make(chan struct{})
	defer close(stop)

	go func() {
		select {
		case <-changed:
			cancel()
		case <-stop:
		}
	}()

	state, err := readState(askCtx, conn)
	if err == nil {
		c.learn(asked, conn, state)

		return
	}

	// If the connection is broken, its keeper finds it out.
	pause(askCtx, retryPause)
}

// await waits for the answer. If another leader is elected meanwhile, it does not
// wait for long.
func (c *Client) await(future tarantool.Future, conn connection) error {
	var grace <-chan time.Time

	for {
		leader, changed := c.current()
		if grace == nil && leader != nil && leader != conn {
			timer := time.NewTimer(answerGrace)
			defer timer.Stop()

			grace = timer.C
		}

		select {
		case <-future.WaitChan():
			err := answerError(future)
			if err == nil {
				c.trust(conn)
			}

			return err
		case <-grace:
			return tarantool.ClientError{
				Code:  tarantool.CodeTimeouted,
				Msg:   "another leader was elected, and the old one does not answer",
				Cause: nil,
			}
		case <-changed:
		}
	}
}

// choose returns the leader by what is known of the members, or nil. The lock is
// held by the caller.
func (c *Client) choose() *member {
	var (
		heard, connected int
		term             uint64
	)

	for _, member := range c.members {
		if member.heard {
			heard++
		}

		if member.conn != nil {
			connected++
		}

		// The term of a member that is away now counts as well.
		term = max(term, member.state.term)
	}

	// A leader is elected by a majority, and two majorities have a member in
	// common, so a majority knows the latest term. Those that do not answer at
	// all are not waited for.
	if heard < len(c.members) && connected <= len(c.members)/2 {
		return nil
	}

	for _, member := range c.members {
		if member.conn != nil && member.state.notLeader() == "" && member.state.term == term {
			return member
		}
	}

	return nil
}

// unreachable reports whether all the members were tried and none has answered.
// The lock is held by the caller.
func (c *Client) unreachable() bool {
	for _, member := range c.members {
		if !member.heard || member.conn != nil {
			return false
		}
	}

	return true
}

// learn stores what the member has answered.
func (c *Client) learn(member *member, conn connection, state memberState) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// An answer over an old connection is of no interest.
	if member.conn != conn {
		return
	}

	member.answeredAt = time.Now()

	if member.state != state {
		member.state = state

		c.announce()
	}
}

// trust notes that the connection works.
func (c *Client) trust(conn connection) {
	c.setAnsweredAt(conn, time.Now())
}

// distrust makes the next request ask the member again.
func (c *Client) distrust(conn connection) {
	c.setAnsweredAt(conn, time.Time{})
}

func (c *Client) setAnsweredAt(conn connection, when time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, member := range c.members {
		if member.conn == conn {
			member.answeredAt = when
		}
	}
}

// announce wakes all who wait for a change. The lock is held by the caller.
func (c *Client) announce() {
	close(c.changed)

	c.changed = make(chan struct{})
}

// noLeader returns the error that tells what each of the members is. The errors
// of the members are there as a text: what is wrong with one of them is not what
// has happened to the request.
func (c *Client) noLeader(cause error) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var term uint64
	for _, member := range c.members {
		term = max(term, member.state.term)
	}

	reasons := make([]string, 0, len(c.members))
	for _, member := range c.members {
		reasons = append(reasons, member.name+": "+member.notLeader(term))
	}

	return fmt.Errorf("%w: %w (%s)", driver.ErrNotLeader, cause, strings.Join(reasons, "; "))
}

// connectError returns the errors of all the members.
func (c *Client) connectError() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	errs := make([]error, 0, len(c.members))
	for _, member := range c.members {
		errs = append(errs, fmt.Errorf("%s: %w", member.name, tarantoolkind.Mark(member.err, false)))
	}

	return errors.Join(errs...)
}

func withRefusal(err, refusal error) error {
	if refusal == nil || errors.Is(err, ErrClosed) {
		return err
	}

	return fmt.Errorf("%w; the last attempt: %w", err, refusal)
}

// isNotLeader reports whether the instance has refused the request as it is not
// the leader. Nothing was carried out then.
func isNotLeader(err error) bool {
	return errors.Is(tarantoolkind.Mark(err, true), driver.ErrNotLeader)
}

// answerError returns the error of the answer, if it is one. The answer can still
// be decoded then.
func answerError(future tarantool.Future) error {
	response, err := future.GetResponse()
	if err != nil {
		return err //nolint:wrapcheck // The client is a proxy.
	}

	if response.Header().Error == tarantool.ErrorNo {
		return nil
	}

	_, err = response.Decode()

	return err //nolint:wrapcheck // The client is a proxy.
}

// waitFor waits for the change or the end of the context.
func waitFor(ctx context.Context, changed <-chan struct{}) {
	select {
	case <-ctx.Done():
	case <-changed:
	}
}

// pause waits for the time or the end of the context.
func pause(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// trackedRequest knows whether the connection has begun to send it. A connection
// that is closed already does not encode a request.
type trackedRequest struct {
	tarantool.Request

	sent atomic.Bool
}

// Body implements tarantool.Request.
func (r *trackedRequest) Body(resolver tarantool.SchemaResolver, encoder *msgpack.Encoder) error {
	err := r.Request.Body(resolver, encoder)
	// A request that cannot be encoded is not sent, but it must not be repeated.
	r.sent.Store(true)

	return err //nolint:wrapcheck // The request is a proxy.
}

// movingWatcher is a watcher that follows the leader.
type movingWatcher struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Unregister implements tarantool.Watcher.
func (w *movingWatcher) Unregister() {
	w.cancel()
	<-w.done
}
