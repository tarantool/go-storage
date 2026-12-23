package connect

import (
	"time"
)

const (
	defaultDialTimeout = 5 * time.Second
)

// SSLConfig contains SSL/TLS configuration options.
type SSLConfig struct {
	// Enable indicates whether SSL/TLS is enabled.
	Enable bool
	// CaFile is the path to the CA certificate file.
	CaFile string
	// CaPath is the path to a directory containing CA certificate files.
	CaPath string
	// CertFile is the path to the client certificate file.
	CertFile string
	// KeyFile is the path to the client private key file.
	KeyFile string
	// Ciphers is a colon-separated list of cipher suites in OpenSSL format.
	Ciphers string
	// Password is the password for decrypting the private key.
	Password string /* #nosec G117 */
	// PasswordFile is the path to a file containing the password for the private key.
	PasswordFile string
	// VerifyHost indicates whether to verify the server's hostname.
	VerifyHost bool
	// VerifyPeer indicates whether to verify the server's certificate.
	VerifyPeer bool
}

// Config contains connection configuration options.
type Config struct {
	// Endpoints is a list of storage endpoint addresses.
	Endpoints []string
	// Username is the username for authentication.
	Username string
	// Password is the password for authentication.
	Password string /* #nosec G117 */
	// SSL contains SSL/TLS configuration options.
	SSL SSLConfig
	// DialTimeout is the timeout for establishing connections.
	DialTimeout time.Duration
	// LeaderWait makes a TCS storage of several instances work on while its
	// leader changes. It is how long a transaction may wait for a leader; 15
	// seconds cover an election with the default settings of Tarantool. Zero, the
	// default, means not to wait: a transaction fails at once if there is no
	// leader, or if the instance taken for one is not.
	//
	// With LeaderWait the leader is the writable instance of the latest election
	// term that reaches the majority, so Endpoints should have all the instances
	// of the storage. A transaction is sent again only if the storage has not
	// carried it out for sure. If this is not known, the error is
	// driver.ErrOutcomeUnknown, and if there was no leader in time, it is
	// driver.ErrNotLeader. Watches and lockers move to the new leader.
	//
	// Connecting waits for a leader too, and fails if there is none. An etcd
	// cluster finds its leader itself, and LeaderWait does nothing there.
	LeaderWait time.Duration
}

func (c Config) dialTimeout() time.Duration {
	if c.DialTimeout == 0 {
		return defaultDialTimeout
	}

	return c.DialTimeout
}
