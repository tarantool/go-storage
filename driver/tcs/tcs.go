// Package tcs provides a Tarantool config storage driver implementation.
// It enables using Tarantool as a distributed key-value storage backend.
package tcs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2/driver"
	"github.com/tarantool/go-storage/v2/internal/errkind"
	tarantoolkind "github.com/tarantool/go-storage/v2/internal/errkind/tarantool"
	goOperation "github.com/tarantool/go-storage/v2/operation"
	goPredicate "github.com/tarantool/go-storage/v2/predicate"
	"github.com/tarantool/go-storage/v2/tx"
	"github.com/tarantool/go-storage/v2/watch"
)

const watchEventChannelSize = 16

// Client is the minimal connection capability the tcs driver needs: a Doer to
// issue requests and a NewWatcher to subscribe to changes.
// tarantool.Connection and pool.ConnectionAdapter implement this interface.
type Client interface {
	Do(req tarantool.Request) (fut tarantool.Future)
	NewWatcher(key string, callback tarantool.WatchCallback) (tarantool.Watcher, error)
}

// Driver is a Tarantool implementation of the storage driver interface.
// It uses TCS as the underlying key-value storage backend.
type Driver struct {
	conn Client // Tarantool connection pool.
}

var (
	_ driver.Driver = &Driver{} //nolint:exhaustruct

	// ErrUnexpectedResponse is returned when the response from tarantool has unexpected format.
	ErrUnexpectedResponse = errors.New("tcs: unexpected response from tarantool")
)

// New creates a new Tarantool driver instance.
// It establishes connections to Tarantool instances using the provided addresses.
func New(client Client) *Driver {
	return &Driver{conn: client}
}

// Execute executes a transactional operation with conditional logic.
// It processes predicates to determine whether to execute thenOps or elseOps.
// An error has one of the kinds of the driver package if TCS tells enough of it.
//
// TCS refuses a transaction with a predicate on the version or the value of a
// key that does not exist, while in etcd such a predicate is just true or false.
// Execute answers as etcd does: it repeats the refused transaction in a form
// that TCS takes. The answer and the operations are still of one moment and are
// carried out once, but such a call takes three requests or more.
func (d *Driver) Execute(
	ctx context.Context,
	predicates []goPredicate.Predicate,
	thenOps []goOperation.Operation,
	elseOps []goOperation.Operation,
) (tx.Response, error) {
	response, err := d.executeOnce(ctx, predicates, thenOps, elseOps)
	if isAbsentKeyRefusal(err) {
		return d.executeWithAbsentKeys(ctx, predicates, thenOps, elseOps)
	}

	return response, err
}

// Watch monitors changes to a specific key and returns a stream of events.
// event.Key is the watched key with any trailing "/" stripped.
func (d *Driver) Watch(ctx context.Context, key []byte) (<-chan watch.Event, func(), error) {
	rvChan := make(chan watch.Event, watchEventChannelSize)

	emitted := bytes.TrimSuffix(key, []byte("/"))

	watcher, err := d.conn.NewWatcher("config.storage:"+string(key), func(_ tarantool.WatchEvent) {
		select {
		case rvChan <- watch.Event{Key: emitted}:
		case <-ctx.Done():
		}
	})
	if err != nil {
		close(rvChan)
		return nil, nil, fmt.Errorf("failed to create watcher: %w", err)
	}

	var (
		isStoppedOnce = sync.Once{}
		isStopped     = make(chan struct{})
	)

	go func() {
		defer func() {
			// When watcher.Unregister() will finish it's execution - means watcher won't call any more callbacks,
			// that will write messages to rvChan, so we can close it.
			watcher.Unregister()
			close(rvChan)
		}()

		select {
		case <-ctx.Done():
		case <-isStopped:
		}
	}()

	return rvChan, func() { isStoppedOnce.Do(func() { close(isStopped) }) }, nil
}

// executeOnce sends one transaction to TCS and returns its answer as it is.
func (d *Driver) executeOnce(
	ctx context.Context,
	predicates []goPredicate.Predicate,
	thenOps []goOperation.Operation,
	elseOps []goOperation.Operation,
) (tx.Response, error) {
	txnArg := newTxnRequest(predicates, thenOps, elseOps)

	req := tarantool.NewCallRequest("config.storage.txn").
		Args([]any{txnArg}).Context(ctx)

	// Nothing is sent if the context has ended already.
	writes := ctx.Err() == nil && errkind.Writes(thenOps, elseOps)

	var result []txnResponse

	switch err := d.conn.Do(req).GetTyped(&result); {
	case err != nil:
		return tx.Response{}, fmt.Errorf("failed to execute transaction: %w", tarantoolkind.Mark(err, writes))
	case len(result) != 1:
		return tx.Response{}, fmt.Errorf("%w: expected 1 response, got %d", ErrUnexpectedResponse, len(result))
	}

	return result[0].asTxnResponse(), nil
}
