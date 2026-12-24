package driver

import "errors"

// Kinds of the errors of a transaction that all the drivers have in common. A
// driver wraps the error of its storage together with the kind, so both can be
// found in the chain with errors.Is and errors.As, also through storage.Prefixed
// and the integrity package. The functions of the connect package return
// ErrUnauthenticated too. The errors of lockers have no kinds.
//
// An error has a kind only if the driver is sure of it. An error without one is
// an error that the driver knows nothing about: in particular, it does not mean
// that nothing was carried out.
var (
	// ErrPermissionDenied means that the account has no right to do this. Nothing
	// was carried out.
	ErrPermissionDenied = errors.New("permission denied")

	// ErrUnauthenticated means that the storage did not accept the account: the
	// name or the password is wrong, or there is none where one is needed.
	// Nothing was carried out.
	ErrUnauthenticated = errors.New("not authenticated")

	// ErrNotLeader means that the request came to an instance that is not the
	// leader of the storage or has lost the majority, or that no leader was found
	// to send it to. Nothing was carried out, so the request can be repeated.
	ErrNotLeader = errors.New("no leader has taken the request")

	// ErrTooLarge means that a value or the whole request is larger than the
	// storage takes. Nothing was carried out.
	ErrTooLarge = errors.New("too large")

	// ErrOutcomeUnknown means that a transaction with a Put or a Delete was sent
	// and there was no answer whether it was carried out: the connection was
	// lost, the time has ended, or the majority did not confirm it in time. It may
	// be carried out even later. It must not be repeated blindly: read the
	// storage first.
	//
	// The context error, if there is one, is in the chain as well. A transaction
	// that only reads never has this kind.
	ErrOutcomeUnknown = errors.New("it is not known whether the transaction was carried out")
)
