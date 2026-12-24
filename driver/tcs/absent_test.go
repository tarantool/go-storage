package tcs_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/tarantool/go-storage/v2/driver/tcs"
	gsTesting "github.com/tarantool/go-storage/v2/internal/testing"
	"github.com/tarantool/go-storage/v2/operation"
	"github.com/tarantool/go-storage/v2/predicate"
	"github.com/tarantool/go-storage/v2/tx"
)

// sentTxn is a transaction as TCS sees it.
type sentTxn struct {
	Predicates [][]any `msgpack:"predicates"`
	OnSuccess  [][]any `msgpack:"on_success"`
	OnFailure  [][]any `msgpack:"on_failure"`
}

func sentTxns(t *testing.T, doer *gsTesting.MockDoer) []sentTxn {
	t.Helper()

	txns := make([]sentTxn, 0, len(doer.Requests))

	for _, request := range doer.Requests {
		var buf bytes.Buffer

		require.NoError(t, request.Body(nil, msgpack.NewEncoder(&buf)))

		var body struct {
			Args []sentTxn
		}

		decoder := msgpack.NewDecoder(&buf)

		length, err := decoder.DecodeMapLen()
		require.NoError(t, err)

		for range length {
			key, err := decoder.DecodeInt()
			require.NoError(t, err)

			if iproto.Key(key) == iproto.IPROTO_TUPLE {
				require.NoError(t, decoder.Decode(&body.Args))
			} else {
				require.NoError(t, decoder.Skip())
			}
		}

		txns = append(txns, body.Args...)
	}

	return txns
}

func refusal(text string) error {
	return tarantool.ServerError{Code: iproto.ER_PROC_LUA, Msg: text, ExtendedInfo: nil}
}

func absentKeyRefusal() error {
	return refusal("storage.lua:2: predicate 1 error: storage.lua:1: record must exist to use mod_revision")
}

func record(path, value string, version int64) map[string]any {
	return map[string]any{"path": path, "value": value, "mod_revision": version}
}

// executeSwap runs a compare-and-swap of /key against the given answers.
func executeSwap(t *testing.T, pred predicate.Predicate, answers ...any) (tx.Response, []sentTxn, error) {
	t.Helper()

	doer := gsTesting.NewMockDoer(t, answers...)
	driver := tcs.New(gsTesting.NewMockDoerWithWatcher(doer, nil))

	response, err := driver.Execute(context.Background(),
		[]predicate.Predicate{pred},
		[]operation.Operation{operation.Put([]byte("/key"), []byte("then"))},
		[]operation.Operation{operation.Put([]byte("/key"), []byte("else"))},
	)

	return response, sentTxns(t, doer), err
}

var (
	putThen = [][]any{{"put", "/key", "then"}}           //nolint:gochecknoglobals
	putElse = [][]any{{"put", "/key", "else"}}           //nolint:gochecknoglobals
	getKey  = [][]any{{"get", "/key"}}                   //nolint:gochecknoglobals
	absent  = [][]any{{"count", "==", int64(0), "/key"}} //nolint:gochecknoglobals
)

func TestDriver_Execute_AbsentKey(t *testing.T) {
	t.Parallel()

	response, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key"), 5),
		absentKeyRefusal(),
		newResponse(true, [][]any{{}}),
		newResponse(true, [][]any{{}}),
	)
	require.NoError(t, err)
	assert.False(t, response.Succeeded)

	require.Len(t, sent, 3)
	assert.Equal(t, sentTxn{Predicates: nil, OnSuccess: getKey, OnFailure: nil}, sent[1])
	assert.Equal(t, sentTxn{Predicates: absent, OnSuccess: putElse, OnFailure: nil}, sent[2])
}

// TestDriver_Execute_AbsentKey_Returned checks that nothing is decided from what
// is not true any more: the key is written again after it was seen as absent.
func TestDriver_Execute_AbsentKey_Returned(t *testing.T) {
	t.Parallel()

	response, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key"), 5),
		absentKeyRefusal(),
		newResponse(true, [][]any{{}}),
		newResponse(false, [][]any{}),
		newResponse(true, [][]any{{record("/key", "value", 5)}}),
		newResponse(true, [][]any{{}}),
	)
	require.NoError(t, err)
	assert.True(t, response.Succeeded)

	require.Len(t, sent, 5)
	assert.Equal(t, getKey, sent[3].OnSuccess)
	assert.Equal(t, sentTxn{
		Predicates: [][]any{{"mod_revision", "==", int64(5), "/key"}},
		OnSuccess:  putThen,
		OnFailure:  nil,
	}, sent[4])
}

// TestDriver_Execute_AbsentKey_Changed is the same with a key that returned with
// another version: Else depends on this version, as it is what makes it right.
func TestDriver_Execute_AbsentKey_Changed(t *testing.T) {
	t.Parallel()

	response, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key"), 5),
		absentKeyRefusal(),
		newResponse(true, [][]any{{record("/key", "value", 7)}}),
		absentKeyRefusal(),
		newResponse(true, [][]any{{}}),
		newResponse(true, [][]any{{}}),
	)
	require.NoError(t, err)
	assert.False(t, response.Succeeded)

	require.Len(t, sent, 5)
	assert.Equal(t, sentTxn{
		Predicates: [][]any{{"mod_revision", "==", int64(7), "/key"}},
		OnSuccess:  putElse,
		OnFailure:  nil,
	}, sent[2])
	assert.Equal(t, sentTxn{Predicates: absent, OnSuccess: putElse, OnFailure: nil}, sent[4])
}

func TestDriver_Execute_AbsentKey_TrueForAbsent(t *testing.T) {
	t.Parallel()

	response, sent, err := executeSwap(t, predicate.VersionNotEqual([]byte("/key"), 5),
		absentKeyRefusal(),
		newResponse(true, [][]any{{}}),
		newResponse(true, [][]any{{}}),
	)
	require.NoError(t, err)
	assert.True(t, response.Succeeded)

	require.Len(t, sent, 3)
	assert.Equal(t, sentTxn{Predicates: absent, OnSuccess: putThen, OnFailure: nil}, sent[2])
}

// TestDriver_Execute_AbsentKey_Error checks that an error ends it: after one the
// operations may have been carried out, and must not be sent again.
func TestDriver_Execute_AbsentKey_Error(t *testing.T) {
	t.Parallel()

	errLost := errors.New("connection lost")

	t.Run("reading", func(t *testing.T) {
		t.Parallel()

		_, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key"), 5), absentKeyRefusal(), errLost)
		require.ErrorIs(t, err, errLost)
		assert.Len(t, sent, 2)
	})

	t.Run("operations", func(t *testing.T) {
		t.Parallel()

		_, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key"), 5),
			absentKeyRefusal(), newResponse(true, [][]any{{}}), errLost)
		require.ErrorIs(t, err, errLost)
		assert.Len(t, sent, 3)
	})
}

func TestDriver_Execute_OtherRefusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{"another predicate error", refusal("predicate 1 error: compare operands must have the same type")},
		{"an operation with the text in its key", refusal(
			`on_success error: operation 1 error: invalid path: "record must exist to use value"`)},
		{"another code", tarantool.ServerError{
			Code:         iproto.ER_READONLY,
			Msg:          "predicate 1 error: record must exist to use value",
			ExtendedInfo: nil,
		}},
		{"not an error of the server", errors.New("predicate 1 error: record must exist to use value")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key"), 5), tt.err)
			require.ErrorIs(t, err, tt.err)
			assert.Len(t, sent, 1)
		})
	}
}

// TestDriver_Execute_AbsentKey_Undecidable checks the predicates that no driver
// can answer: they stay an error when another key is absent.
func TestDriver_Execute_AbsentKey_Undecidable(t *testing.T) {
	t.Parallel()

	t.Run("type of the value", func(t *testing.T) {
		t.Parallel()

		_, sent, err := executeSwap(t, predicate.ValueEqual([]byte("/key"), 5),
			absentKeyRefusal(), newResponse(true, [][]any{{}}))
		require.ErrorContains(t, err, "unsupported predicate: value of type int")
		assert.Len(t, sent, 2)
	})

	t.Run("version of a prefix", func(t *testing.T) {
		t.Parallel()

		_, sent, err := executeSwap(t, predicate.VersionEqual([]byte("/key/"), 5), absentKeyRefusal())
		require.ErrorContains(t, err, "a prefix can only be compared")
		assert.Len(t, sent, 1)
	})
}
