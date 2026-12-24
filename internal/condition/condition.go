// Package condition evaluates predicates on the side of the client. It follows
// the rules of etcd, which all the drivers share: the version of a key that does
// not exist is 0, and a comparison with a value that does not exist is false.
package condition

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/tarantool/go-storage/v2/kv"
	"github.com/tarantool/go-storage/v2/predicate"
)

var (
	// ErrUnsupported is returned for a predicate that no driver supports.
	ErrUnsupported = errors.New("unsupported predicate")

	prefixSuffix = []byte("/") //nolint:gochecknoglobals
)

// IsPrefix reports whether the key of the predicate is a prefix.
func IsPrefix(pred predicate.Predicate) bool {
	return bytes.HasSuffix(pred.Key(), prefixSuffix)
}

// IsPresence reports whether the predicate asks if something exists: it is
// VersionEqual(key, 0) or VersionNotEqual(key, 0). These are the only predicates
// that have a meaning for a prefix.
func IsPresence(pred predicate.Predicate) bool {
	if pred.Target() != predicate.TargetVersion {
		return false
	}

	if pred.Operation() != predicate.OpEqual && pred.Operation() != predicate.OpNotEqual {
		return false
	}

	version, ok := pred.Value().(int64)

	return ok && version == 0
}

// Holds reports whether the predicate is true. The values are what Get returns
// for the key of the predicate.
func Holds(pred predicate.Predicate, values []kv.KeyValue) (bool, error) {
	if IsPresence(pred) {
		return (len(values) == 0) == (pred.Operation() == predicate.OpEqual), nil
	}

	switch pred.Target() {
	case predicate.TargetVersion:
		return versionHolds(pred, values)
	case predicate.TargetValue:
		return valueHolds(pred, values)
	default:
		return false, fmt.Errorf("%w: target %s", ErrUnsupported, pred.Target())
	}
}

func versionHolds(pred predicate.Predicate, values []kv.KeyValue) (bool, error) {
	expected, ok := pred.Value().(int64)
	if !ok {
		return false, fmt.Errorf("%w: version of type %T", ErrUnsupported, pred.Value())
	}

	var version int64
	if len(values) > 0 {
		version = values[0].ModRevision
	}

	switch pred.Operation() {
	case predicate.OpEqual:
		return version == expected, nil
	case predicate.OpNotEqual:
		return version != expected, nil
	case predicate.OpGreater:
		return version > expected, nil
	case predicate.OpLess:
		return version < expected, nil
	default:
		return false, fmt.Errorf("%w: operation %s", ErrUnsupported, pred.Operation())
	}
}

func valueHolds(pred predicate.Predicate, values []kv.KeyValue) (bool, error) {
	var expected []byte

	switch value := pred.Value().(type) {
	case []byte:
		expected = value
	case string:
		expected = []byte(value)
	default:
		return false, fmt.Errorf("%w: value of type %T", ErrUnsupported, pred.Value())
	}

	if pred.Operation() != predicate.OpEqual && pred.Operation() != predicate.OpNotEqual {
		return false, fmt.Errorf("%w: operation %s for a value", ErrUnsupported, pred.Operation())
	}

	if len(values) == 0 {
		return false, nil
	}

	return bytes.Equal(values[0].Value, expected) == (pred.Operation() == predicate.OpEqual), nil
}
