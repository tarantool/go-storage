// Package predicate provides types and interfaces for conditional operations.
// It defines predicate logic used in transactional conditional execution.
//
// A predicate on a key that does not exist is not an error. The version of such
// a key is 0, so VersionEqual(key, 5) is false, while VersionNotEqual(key, 5) and
// VersionLess(key, 5) are true. Its value is equal to nothing and is not
// different from anything either: both ValueEqual and ValueNotEqual are false.
// All the drivers follow these rules.
//
// A key that ends with "/" is a prefix here, as it is for operations, and there
// are two predicates for it: VersionEqual(prefix, 0) is true if nothing is under
// the prefix, and VersionNotEqual(prefix, 0) if anything is. The other predicates
// have no meaning for a prefix and are not to be used: TCS refuses them, and etcd
// looks for a key of this very name.
package predicate

// Predicate represents a condition used for conditional operations.
// Predicates are used in transactions to specify conditions for execution.
type Predicate interface {
	// Key returns the key that this predicate applies to.
	Key() []byte
	// Operation returns the comparison operation (Equal, NotEqual, Greater, Less).
	Operation() Op
	// Target returns what aspect of the key to compare (Version, Value).
	Target() Target
	// Value returns the comparison value for the predicate.
	Value() any
}

// predicate is the concrete implementation of the Predicate interface.
// It represents a condition used for conditional operations in transactions.
type predicate struct {
	key    []byte
	op     Op
	target Target
	value  any
}

// Key returns the key that this predicate applies to.
func (p predicate) Key() []byte {
	return p.key
}

// Operation returns the comparison operation (Equal, NotEqual, Greater, Less).
func (p predicate) Operation() Op {
	return p.op
}

// Target returns what aspect of the record to compare (e.g. Version or Value).
func (p predicate) Target() Target {
	return p.target
}

// Value returns the comparison value for the predicate.
func (p predicate) Value() any {
	return p.value
}

// normalizeValue canonicalizes a value-predicate comparison value so every
// driver receives the same representation: a string is converted to []byte.
// Other types pass through unchanged. This closes a substitutability gap where
// a string value worked on some drivers but was rejected by others.
func normalizeValue(value any) any {
	if s, ok := value.(string); ok {
		return []byte(s)
	}

	return value
}

// ValueNotEqual creates a predicate that checks if a key's value is not equal to the specified value.
//
// Note: it is false for a key that does not exist.
func ValueNotEqual(key []byte, value any) Predicate {
	return &predicate{
		key:    key,
		op:     OpNotEqual,
		target: TargetValue,
		value:  normalizeValue(value),
	}
}

// ValueEqual creates a predicate that checks if a key's value equals the specified value.
func ValueEqual(key []byte, value any) Predicate {
	return &predicate{
		key:    key,
		op:     OpEqual,
		target: TargetValue,
		value:  normalizeValue(value),
	}
}

// VersionEqual creates a predicate that checks if a key's version equals the specified version.
//
// Note: passing version == 0 is the canonical "key absent" check (etcd idiom).
// The TCS driver transparently rewrites this shape to its native count == 0
// predicate on the wire, since TCS errors when mod_revision references a
// non-existent key. On etcd it stays as ModRevision == 0.
func VersionEqual(key []byte, version int64) Predicate {
	return &predicate{
		key:    key,
		op:     OpEqual,
		target: TargetVersion,
		value:  version,
	}
}

// VersionNotEqual creates a predicate that checks if a key's version is not equal to the specified version.
//
// Note: passing version == 0 is the canonical "key present" check (etcd idiom).
// The TCS driver transparently rewrites this shape to its native count != 0
// predicate on the wire, since TCS errors when mod_revision references a
// non-existent key. On etcd it stays as ModRevision != 0.
func VersionNotEqual(key []byte, version int64) Predicate {
	return &predicate{
		key:    key,
		op:     OpNotEqual,
		target: TargetVersion,
		value:  version,
	}
}

// VersionGreater creates a predicate that checks if a key's version is greater than the specified version.
func VersionGreater(key []byte, version int64) Predicate {
	return &predicate{
		key:    key,
		op:     OpGreater,
		target: TargetVersion,
		value:  version,
	}
}

// VersionLess creates a predicate that checks if a key's version is less than the specified version.
func VersionLess(key []byte, version int64) Predicate {
	return &predicate{
		key:    key,
		op:     OpLess,
		target: TargetVersion,
		value:  version,
	}
}
