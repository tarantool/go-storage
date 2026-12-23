package tcsleader //nolint:testpackage // The model takes the place of the network.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/vmihailenco/msgpack/v5"
)

// This is a model of a config storage of three instances. It keeps to what
// elections guarantee: a leader is elected by a majority, and a write is carried
// out only with a majority behind it. A write that a leader without a majority
// has taken may be carried out by the next one or not. The clock is that of
// testing/synctest, so the tests take no real time.

const (
	modelLatency = time.Millisecond
	// modelSynchro is how long a leader waits for the majority.
	modelSynchro = 5 * time.Second
	modelAnswer  = time.Second
	modelWait    = 15 * time.Second
)

var errModelRefused = errors.New("model: connection refused")

type model struct {
	mu    sync.Mutex
	nodes []*modelNode
	// term is the latest term a leader was elected in.
	term uint64
	// applied counts how many times the write of a key was carried out.
	applied map[string]int
	// sentTo are the instances that got the write of a key, in order.
	sentTo map[string][]int
	// adopt says whether the next leader carries out what the old one has taken.
	adopt func() bool
	// servers are the instances at work. They go on if the client gives up.
	servers sync.WaitGroup
}

type modelNode struct {
	model *model
	idx   int

	alive    bool
	readOnly bool
	alone    bool
	term     uint64
	// frozen is closed when the instance goes on, nil if it is not frozen.
	frozen chan struct{}
	// mute makes the instance take a write and never answer.
	mute bool
	// refusals is how many writes are to be refused by a leader that has just
	// lost its place, though it tells that it is writable.
	refusals int
	conns    []*modelConn
}

func newModel() *model {
	storage := &model{ //nolint:exhaustruct
		applied: map[string]int{},
		sentTo:  map[string][]int{},
		adopt:   func() bool { return false },
	}

	for idx := range 3 {
		storage.nodes = append(storage.nodes, &modelNode{ //nolint:exhaustruct
			model: storage, idx: idx, alive: true, readOnly: true, term: 1,
		})
	}

	storage.elect(0)

	return storage
}

// connect returns a client that is connected to the model.
func (m *model) connect(t *testing.T) *Client {
	t.Helper()

	client, err := m.tryConnect(context.Background())
	require.NoError(t, err)

	return client
}

func (m *model) tryConnect(ctx context.Context) (*Client, error) {
	members := make([]*member, 0, len(m.nodes))
	for _, node := range m.nodes {
		members = append(members, newMember(fmt.Sprintf("node-%d", node.idx), node.dial))
	}

	return start(ctx, members, Options{Wait: modelWait, AnswerTimeout: modelAnswer})
}

// change runs the function under the lock and tells the watchers.
func (m *model) change(change func()) {
	m.mu.Lock()
	defer m.mu.Unlock()

	change()

	for _, node := range m.nodes {
		if node.alive && node.frozen == nil {
			node.broadcast(statusEvent, electionEvent, storageEvent)
		}
	}
}

func (m *model) elect(idx int) {
	m.change(func() { m.electLocked(idx) })
}

// electLocked makes the instance the leader of a new term, if there are votes.
// All who can be reached know it. The others do not.
func (m *model) electLocked(idx int) {
	leader := m.nodes[idx]
	if !m.majority(leader) {
		return
	}

	m.term++

	for _, node := range m.nodes {
		if node.alive && node.frozen == nil && !node.alone {
			node.term, node.readOnly = m.term, node != leader
		}
	}
}

// majority reports whether the instance reaches more than a half. The lock is held.
func (m *model) majority(node *modelNode) bool {
	count := 0

	for _, other := range m.nodes {
		if other.alive && other.frozen == nil && !other.alone {
			count++
		}
	}

	return node.alive && node.frozen == nil && !node.alone && count > len(m.nodes)/2
}

func (m *model) freeze(idx int) {
	m.change(func() {
		if m.nodes[idx].frozen == nil {
			m.nodes[idx].frozen = make(chan struct{})
		}
	})
}

func (m *model) thaw(idx int) {
	m.change(func() { m.nodes[idx].thaw() })
}

func (m *model) kill(idx int) {
	m.change(func() {
		node := m.nodes[idx]
		node.thaw()

		node.alive, node.readOnly, node.alone = false, true, false
		node.dropConnections()
	})
}

func (m *model) restart(idx int) {
	m.change(func() { m.nodes[idx].alive = true })
}

// heal mends everything and elects a leader.
func (m *model) heal(leader int) {
	m.change(func() {
		for _, node := range m.nodes {
			node.thaw()

			node.alive, node.alone, node.mute, node.refusals = true, false, false, 0
		}

		m.electLocked(leader)
	})
}

func (m *model) appliedTimes(key string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.applied[key]
}

func (n *modelNode) thaw() {
	if n.frozen != nil {
		close(n.frozen)

		n.frozen = nil
	}
}

func (n *modelNode) dropConnections() {
	for _, conn := range n.conns {
		conn.drop()
	}

	n.conns = nil
}

// broadcast runs the watchers of the keys. The lock is held.
func (n *modelNode) broadcast(keys ...string) {
	for _, conn := range n.conns {
		for _, watcher := range conn.watchers {
			if slices.Contains(keys, watcher.key) {
				watcher.notify()
			}
		}
	}
}

func (n *modelNode) dial(ctx context.Context) (connection, error) {
	pause(ctx, modelLatency)

	n.model.mu.Lock()
	defer n.model.mu.Unlock()

	for n.frozen != nil {
		n.unlockedWait(ctx.Done())

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}

	if !n.alive {
		return nil, errModelRefused
	}

	conn := &modelConn{node: n, lost: make(chan struct{}), watchers: nil}

	n.conns = append(n.conns, conn)

	return conn, nil
}

// unlockedWait waits for the instance to go on or for the channel. The lock is
// released meanwhile.
func (n *modelNode) unlockedWait(done <-chan struct{}) {
	frozen := n.frozen

	n.model.mu.Unlock()
	defer n.model.mu.Lock()

	select {
	case <-frozen:
	case <-done:
	}
}

type modelConn struct {
	node     *modelNode
	lost     chan struct{}
	watchers []*modelWatcher
}

func (c *modelConn) Lost() <-chan struct{} { return c.lost }

func (c *modelConn) Close() error {
	c.node.model.mu.Lock()
	defer c.node.model.mu.Unlock()

	c.drop()

	return nil
}

func (c *modelConn) Do(req tarantool.Request) tarantool.Future {
	closed := tarantool.ClientError{Code: tarantool.CodeConnectionClosed, Msg: "", Cause: nil}
	if c.isLost() {
		// The request is not encoded.
		return tarantool.NewFutureWithErr(req, closed)
	}

	var body bytes.Buffer

	err := req.Body(nil, msgpack.NewEncoder(&body))
	if err != nil {
		return tarantool.NewFutureWithErr(req, err)
	}

	answered := &modelFuture{Future: nil, done: make(chan struct{})}
	answer := make(chan tarantool.Future, 1)

	c.node.model.servers.Go(func() {
		time.Sleep(modelLatency)

		answer <- c.node.serve(c, req, body.Bytes())
	})

	done := context.Background().Done()
	if req.Ctx() != nil {
		done = req.Ctx().Done()
	}

	go func() {
		defer close(answered.done)

		select {
		case answered.Future = <-answer:
			if answered.Future != nil {
				return
			}

			// There is no answer, and there will be none.
			select {
			case <-c.lost:
				answered.Future = tarantool.NewFutureWithErr(req, closed)
			case <-done:
				answered.Future = tarantool.NewFutureWithErr(req, req.Ctx().Err())
			}
		case <-c.lost:
			answered.Future = tarantool.NewFutureWithErr(req, closed)
		case <-done:
			answered.Future = tarantool.NewFutureWithErr(req, req.Ctx().Err())
		}
	}()

	return answered
}

func (c *modelConn) NewWatcher(key string, callback tarantool.WatchCallback) (tarantool.Watcher, error) {
	watcher := &modelWatcher{
		key:  key,
		news: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}

	c.node.model.mu.Lock()
	defer c.node.model.mu.Unlock()

	if c.isLost() {
		return nil, errModelRefused
	}

	c.watchers = append(c.watchers, watcher)

	go watcher.run(callback)

	// The first event comes at once.
	watcher.notify()

	return watcher, nil
}

func (c *modelConn) drop() {
	if !c.isLost() {
		close(c.lost)
	}
}

func (c *modelConn) isLost() bool {
	select {
	case <-c.lost:
		return true
	default:
		return false
	}
}

type modelWatcher struct {
	key  string
	news chan struct{}
	stop chan struct{}
	done chan struct{}
}

func (w *modelWatcher) Unregister() {
	close(w.stop)
	<-w.done
}

func (w *modelWatcher) notify() {
	select {
	case w.news <- struct{}{}:
	default:
	}
}

func (w *modelWatcher) run(callback tarantool.WatchCallback) {
	defer close(w.done)

	for {
		select {
		case <-w.stop:
			return
		case <-w.news:
			callback(tarantool.WatchEvent{Conn: nil, Key: w.key, Value: nil})
		}
	}
}

// modelFuture is a future that the model finishes later.
type modelFuture struct {
	tarantool.Future

	done chan struct{}
}

func (f *modelFuture) WaitChan() <-chan struct{} { return f.done }

func (f *modelFuture) GetTyped(result any) error {
	<-f.done

	return f.Future.GetTyped(result)
}

func (f *modelFuture) GetResponse() (tarantool.Response, error) {
	<-f.done

	return f.Future.GetResponse()
}

// serve is what the instance does with a request. It returns nil if there is to
// be no answer.
func (n *modelNode) serve(conn *modelConn, req tarantool.Request, body []byte) tarantool.Future {
	n.model.mu.Lock()
	defer n.model.mu.Unlock()

	for n.frozen != nil {
		n.unlockedWait(nil)
	}

	if !n.alive || conn.isLost() {
		return nil
	}

	var fields map[iproto.Key]msgpack.RawMessage

	err := msgpack.Unmarshal(body, &fields)
	if err != nil {
		panic(err)
	}

	if req.Type() == iproto.IPROTO_WATCH_ONCE {
		var key string

		_ = msgpack.Unmarshal(fields[iproto.IPROTO_EVENT_KEY], &key)

		return modelAnswerOf(req, n.event(key))
	}

	var args []struct {
		OnSuccess [][]string `msgpack:"on_success"`
	}

	err = msgpack.Unmarshal(fields[iproto.IPROTO_TUPLE], &args)
	if err != nil {
		panic(err)
	}

	return n.write(req, args[0].OnSuccess[0][1])
}

func (n *modelNode) event(key string) any {
	switch key {
	case statusEvent:
		return map[string]any{"is_ro": n.readOnly}
	case electionEvent:
		return map[string]any{"term": n.term, "is_ro": n.readOnly}
	default:
		status := "connected"
		if n.alone {
			status = disconnected
		}

		return map[string]any{"status": status}
	}
}

// write is a transaction that writes the key.
func (n *modelNode) write(req tarantool.Request, key string) tarantool.Future {
	const readOnly = "storage.lua:1: on_success error: storage.lua:2: " +
		"operation 1 error: Can't modify data on a read-only instance"

	refuse := func(code iproto.Error, text string) tarantool.Future {
		return tarantool.NewFutureWithErr(req, tarantool.ServerError{Code: code, Msg: text, ExtendedInfo: nil})
	}

	n.model.sentTo[key] = append(n.model.sentTo[key], n.idx)

	switch {
	case n.alone && n.readOnly:
		return refuse(iproto.ER_PROC_LUA, "storage.lua:1: bad storage status: disconnected")
	case n.readOnly:
		return refuse(iproto.ER_PROC_LUA, readOnly)
	case n.refusals > 0:
		n.refusals--

		return refuse(iproto.ER_PROC_LUA, readOnly)
	case n.mute:
		return nil
	case n.term < n.model.term || !n.model.majority(n):
		if n.model.adopt() {
			n.model.apply(key)
		}

		n.model.mu.Unlock()
		time.Sleep(modelSynchro)
		n.model.mu.Lock()

		return refuse(iproto.ER_SYNC_ROLLBACK, "A rollback for a synchronous transaction is received")
	}

	n.model.apply(key)

	return modelAnswerOf(req, map[string]any{
		"data":     map[string]any{"is_success": true, "responses": []any{[]any{}}},
		"revision": 1,
	})
}

func (m *model) apply(key string) {
	m.applied[key]++

	for _, node := range m.nodes {
		if node.alive && node.frozen == nil && !node.alone {
			node.broadcast("config.storage:" + key)
		}
	}
}

func modelAnswerOf(req tarantool.Request, value any) tarantool.Future {
	body, err := msgpack.Marshal(map[iproto.Key]any{iproto.IPROTO_DATA: []any{value}})
	if err != nil {
		panic(err)
	}

	future, err := tarantool.NewFutureWithResponse(req,
		tarantool.Header{RequestId: 0, Error: tarantool.ErrorNo}, bytes.NewReader(body))
	if err != nil {
		panic(err)
	}

	return future
}
