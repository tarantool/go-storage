package tcs_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/tarantool/go-storage/v2/driver/tcs"
	gsTesting "github.com/tarantool/go-storage/v2/internal/testing"
	"github.com/tarantool/go-storage/v2/locker"
)

var errFakeLink = errors.New("connection is not ready")

// fakeServer is a config storage in memory with the calls the locker needs. It
// lets a test run in the virtual time of testing/synctest, and break the
// connection at a chosen moment. What it answers was taken from Tarantool 3.7.
type fakeServer struct {
	mu       sync.Mutex
	revision int64
	entries  map[string]*fakeEntry
	watchers map[*fakeWatcher]struct{}
}

type fakeEntry struct {
	value    string
	revision int64
	expires  time.Time
	expiry   *time.Timer
}

func newFakeServer() *fakeServer {
	return &fakeServer{
		mu:       sync.Mutex{},
		revision: 0,
		entries:  map[string]*fakeEntry{},
		watchers: map[*fakeWatcher]struct{}{},
	}
}

// keys returns the keys that are there.
func (s *fakeServer) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Sorted(maps.Keys(s.entries))
}

// watching returns the number of the watchers.
func (s *fakeServer) watching() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.watchers)
}

// remove removes the keys at once, as their TTL or a user does.
func (s *fakeServer) remove(keys ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, key := range keys {
		s.removeLocked(key)
	}
}

func (s *fakeServer) removeLocked(key string) {
	entry, ok := s.entries[key]
	if !ok {
		return
	}

	entry.expiry.Stop()
	delete(s.entries, key)

	for watcher := range s.watchers {
		if watcher.key == key {
			go watcher.notify()
		}
	}
}

// jump moves the clock of the server forward.
func (s *fakeServer) jump(by time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, entry := range s.entries {
		entry.expires = entry.expires.Add(-by)
		entry.expiry.Reset(time.Until(entry.expires))
	}
}

// call carries out a call and returns the only element of its answer.
func (s *fakeServer) call(name string, args []any) any {
	s.mu.Lock()
	defer s.mu.Unlock()

	path, _ := first(args).(string)

	switch name {
	case "info":
		return map[string]any{"features": map[string]any{"ttl": true, "keepalive": true}}
	case "put":
		options, _ := args[2].(map[string]any)
		value, _ := args[1].(string)

		s.revision++

		s.entries[path] = &fakeEntry{
			value:    value,
			revision: s.revision,
			expires:  time.Time{},
			expiry:   time.AfterFunc(time.Hour, func() { s.remove(path) }),
		}
		s.prolong(path, options["ttl"])

		return map[string]any{"revision": s.revision}
	case "keepalive":
		_, ok := s.entries[path]
		if ok {
			s.prolong(path, args[1])
		}

		return map[string]any{"data": map[string]any{"ok": ok}, "revision": s.revision}
	case "delete":
		s.revision++
		s.removeLocked(path)

		return map[string]any{"data": []any{}, "revision": s.revision}
	case "get":
		data := []any{}

		for key, entry := range s.entries {
			if key == path || strings.HasSuffix(path, "/") && strings.HasPrefix(key, path) {
				data = append(data, map[string]any{
					"path": key, "value": entry.value, "mod_revision": entry.revision,
				})
			}
		}

		return map[string]any{"data": data, "revision": s.revision}
	default:
		panic("unexpected call of " + name)
	}
}

func (s *fakeServer) prolong(path string, ttl any) {
	seconds, ok := ttl.(int8)
	if !ok {
		panic(fmt.Sprintf("unexpected ttl %v of type %T", ttl, ttl))
	}

	// The server never removes a key early, and does it a moment later.
	entry := s.entries[path]

	entry.expires = time.Now().Add(time.Duration(seconds)*time.Second + time.Millisecond)
	entry.expiry.Reset(time.Until(entry.expires))
}

func first(args []any) any {
	if len(args) == 0 {
		return nil
	}

	return args[0]
}

// linkMode says what becomes of a call.
type linkMode int

const (
	// linkUp carries the call out.
	linkUp linkMode = iota
	// linkDown fails the call at once.
	linkDown
	// linkHeld holds the call back until the link is up again, and the server
	// carries it out then.
	linkHeld
	// linkMute carries the call out and loses the answer.
	linkMute
)

// fakeLink is a connection to a fakeServer.
type fakeLink struct {
	server *fakeServer

	mu    sync.Mutex
	modes map[string]linkMode
	mode  linkMode
	held  []func()
	calls map[string]int
}

var _ tcs.Client = (*fakeLink)(nil)

func (s *fakeServer) connect() *fakeLink {
	return &fakeLink{
		server: s,
		mu:     sync.Mutex{},
		modes:  map[string]linkMode{},
		mode:   linkUp,
		held:   nil,
		calls:  map[string]int{},
	}
}

func (l *fakeLink) Do(req tarantool.Request) tarantool.Future {
	name, args := decodeCall(req)

	l.mu.Lock()
	defer l.mu.Unlock()

	l.calls[name]++

	mode, ok := l.modes[name]
	if !ok {
		mode = l.mode
	}

	fut := &fakeFuture{Future: nil, ctx: req.Ctx(), done: make(chan struct{}), answer: nil, err: nil}

	switch mode {
	case linkUp:
		fut.finish(l.server.call(name, args), nil)
	case linkDown:
		fut.finish(nil, errFakeLink)
	case linkHeld:
		l.held = append(l.held, func() { fut.finish(l.server.call(name, args), nil) })
	case linkMute:
		l.server.call(name, args)
	}

	return fut
}

func (l *fakeLink) NewWatcher(key string, callback tarantool.WatchCallback) (tarantool.Watcher, error) {
	watcher := &fakeWatcher{
		server:   l.server,
		key:      strings.TrimPrefix(key, "config.storage:"),
		callback: callback,
	}

	l.server.mu.Lock()
	defer l.server.mu.Unlock()

	l.server.watchers[watcher] = struct{}{}

	// A new watcher is told the state at first.
	go watcher.notify()

	return watcher, nil
}

// set changes the mode for the named calls, or for all of them if none is named.
func (l *fakeLink) set(mode linkMode, names ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(names) == 0 {
		l.mode = mode
		clear(l.modes)
	}

	for _, name := range names {
		l.modes[name] = mode
	}

	if mode == linkUp {
		for _, carryOut := range l.held {
			carryOut()
		}

		l.held = nil
	}
}

// count returns how many times the function was called.
func (l *fakeLink) count(name string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.calls[name]
}

type fakeWatcher struct {
	server   *fakeServer
	key      string
	callback tarantool.WatchCallback
}

func (w *fakeWatcher) Unregister() {
	w.server.mu.Lock()
	defer w.server.mu.Unlock()

	delete(w.server.watchers, w)
}

func (w *fakeWatcher) notify() {
	w.callback(tarantool.WatchEvent{Conn: nil, Key: w.key, Value: nil})
}

// decodeCall returns the function of the config storage a request calls and its
// arguments.
func decodeCall(req tarantool.Request) (string, []any) {
	var buf bytes.Buffer

	err := req.Body(nil, msgpack.NewEncoder(&buf))
	if err != nil {
		panic(err)
	}

	var body struct {
		name string
		args []any
	}

	dec := msgpack.NewDecoder(&buf)

	fields, err := dec.DecodeMapLen()
	if err != nil {
		panic(err)
	}

	for range fields {
		key, err := dec.DecodeInt()
		if err != nil {
			panic(err)
		}

		if iproto.Key(key) == iproto.IPROTO_FUNCTION_NAME {
			body.name, err = dec.DecodeString()
		} else {
			body.args, err = dec.DecodeSlice()
		}

		if err != nil {
			panic(err)
		}
	}

	return strings.TrimPrefix(body.name, "config.storage."), body.args
}

// fakeFuture is a future that ends with its context, as that of a connection.
type fakeFuture struct {
	tarantool.Future

	//nolint:containedctx // it is the context of the request.
	ctx    context.Context
	done   chan struct{}
	answer any
	err    error
}

func (f *fakeFuture) GetTyped(result any) error {
	select {
	case <-f.done:
	case <-f.ctx.Done():
		return fmt.Errorf("context is done: %w", context.Cause(f.ctx))
	}

	if f.err != nil {
		return f.err
	}

	return gsTesting.NewMockResponse(gsTesting.NewT(), []any{f.answer}).DecodeTyped(result)
}

func (f *fakeFuture) finish(answer any, err error) {
	f.answer, f.err = answer, err

	close(f.done)
}

// newFakeLocker returns a locker of the lock /lock over the link.
func newFakeLocker(ctx context.Context, t *testing.T, link *fakeLink, ttl time.Duration) locker.Locker {
	t.Helper()

	lock, err := tcs.New(link).NewLocker(ctx, "/lock", locker.WithTTL(ttl))
	require.NoError(t, err)

	return lock
}
