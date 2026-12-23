package tcs

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/tarantool/go-iproto"
	"github.com/tarantool/go-tarantool/v3"

	"github.com/tarantool/go-storage/v2/internal/condition"
	"github.com/tarantool/go-storage/v2/kv"
	goOperation "github.com/tarantool/go-storage/v2/operation"
	goPredicate "github.com/tarantool/go-storage/v2/predicate"
	"github.com/tarantool/go-storage/v2/tx"
)

// errPrefixPredicate is returned for a predicate that has no meaning for a prefix.
var errPrefixPredicate = errors.New("tcs: a prefix can only be compared with VersionEqual or VersionNotEqual to 0")

// absentKeyRefusal matches the text of the error with which TCS refuses a
// transaction with a predicate on the version or the value of an absent key. The
// error has no code of its own.
var absentKeyRefusal = regexp.MustCompile(`predicate \d+ error: .*record must exist to use (mod_revision|value)$`)

// isAbsentKeyRefusal reports whether TCS refused the transaction because of a
// predicate on an absent key. Nothing of such a transaction is carried out, as
// TCS looks at all the predicates before the first operation.
func isAbsentKeyRefusal(err error) bool {
	var refusal tarantool.ServerError

	return errors.As(err, &refusal) && refusal.Code == iproto.ER_PROC_LUA && absentKeyRefusal.MatchString(refusal.Msg)
}

// executeWithAbsentKeys carries out a transaction that TCS has refused because
// of a predicate on an absent key.
//
// It reads the keys of the predicates, decides which branch is to be taken, and
// sends the operations of this branch under predicates that TCS takes and that
// are true only while the decision is right. If something was changed after the
// reading, they are false and nothing is carried out, so it begins anew. Thus
// the operations are carried out at most once and at a moment when the predicates
// are what the answer says.
//
// Every new turn needs a change made by somebody else in between, so there is no
// limit but the context.
func (d *Driver) executeWithAbsentKeys(
	ctx context.Context,
	predicates []goPredicate.Predicate,
	thenOps []goOperation.Operation,
	elseOps []goOperation.Operation,
) (tx.Response, error) {
	for {
		state, err := d.readPredicateKeys(ctx, predicates)
		if err != nil {
			return tx.Response{}, err
		}

		succeeded, guard, err := decide(predicates, state)
		if err != nil {
			return tx.Response{}, fmt.Errorf("failed to execute transaction: %w", err)
		}

		ops := elseOps
		if succeeded {
			ops = thenOps
		}

		response, err := d.executeOnce(ctx, guard, ops, nil)

		switch {
		case isAbsentKeyRefusal(err):
			// One more key was deleted after the reading.
			continue
		case err != nil:
			return tx.Response{}, err
		case response.Succeeded:
			response.Succeeded = succeeded

			return response, nil
		}
	}
}

// readPredicateKeys returns what is under the keys of the predicates, at one moment.
func (d *Driver) readPredicateKeys(
	ctx context.Context,
	predicates []goPredicate.Predicate,
) (map[string][]kv.KeyValue, error) {
	state := make(map[string][]kv.KeyValue, len(predicates))
	reads := make([]goOperation.Operation, 0, len(predicates))

	for _, pred := range predicates {
		if condition.IsPrefix(pred) && !condition.IsPresence(pred) {
			return nil, fmt.Errorf("failed to execute transaction: %w: %q", errPrefixPredicate, pred.Key())
		}

		if _, ok := state[string(pred.Key())]; ok {
			continue
		}

		state[string(pred.Key())] = nil

		reads = append(reads, goOperation.Get(pred.Key()))
	}

	response, err := d.executeOnce(ctx, nil, reads, nil)
	if err != nil {
		return nil, err
	}

	if len(response.Results) != len(reads) {
		return nil, fmt.Errorf("%w: expected %d results, got %d",
			ErrUnexpectedResponse, len(reads), len(response.Results))
	}

	for i, result := range response.Results {
		state[string(reads[i].Key())] = result.Values
	}

	return state, nil
}

// decide reports whether all the predicates are true for the state, and returns
// the predicates that TCS takes and that are true only while this stays so.
func decide(
	predicates []goPredicate.Predicate,
	state map[string][]kv.KeyValue,
) (bool, []goPredicate.Predicate, error) {
	var (
		guard      = make([]goPredicate.Predicate, 0, len(predicates))
		changeable goPredicate.Predicate
		absent     goPredicate.Predicate
	)

	for _, pred := range predicates {
		values := state[string(pred.Key())]

		holds, err := condition.Holds(pred, values)
		if err != nil {
			return false, nil, err //nolint:wrapcheck // It is wrapped by the caller.
		}

		switch {
		case !holds && len(values) == 0:
			absent = goPredicate.VersionEqual(pred.Key(), 0)
		case !holds && condition.IsPresence(pred):
			changeable = goPredicate.VersionNotEqual(pred.Key(), 0)
		case !holds:
			changeable = goPredicate.VersionEqual(pred.Key(), values[0].ModRevision)
		case len(values) == 0:
			guard = append(guard, goPredicate.VersionEqual(pred.Key(), 0))
		default:
			guard = append(guard, pred)
		}
	}

	// One false predicate is enough. The one on an absent key is preferred, as
	// the changes of a key that exists do not touch it.
	switch {
	case absent != nil:
		return false, []goPredicate.Predicate{absent}, nil
	case changeable != nil:
		return false, []goPredicate.Predicate{changeable}, nil
	default:
		return true, guard, nil
	}
}
