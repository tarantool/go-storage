// Package tcstest runs a Tarantool config storage of some instances for tests.
//
// The helper of go-tarantool starts a storage of one instance. With more of them
// a test can look at what happens without a leader or without a quorum.
package tcstest

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/template"
	"time"

	"github.com/tarantool/go-tarantool/v3"
	"github.com/tarantool/go-tarantool/v3/test_helpers"
)

const (
	// User may do everything with the storage.
	User = "client"
	// UserWithoutSpaces may call the functions of the storage, but may not touch its data.
	UserWithoutSpaces = "caller"
	// UserWithoutRights may do nothing.
	UserWithoutRights = "nobody"
	// Password is the password of all the users.
	Password = "secret"

	admin = "admin"

	readyTimeout = 60 * time.Second
	pollInterval = 50 * time.Millisecond
	askTimeout   = 2 * time.Second
	dirMode      = 0o755
	fileMode     = 0o644
)

var (
	// ErrNotSupported is returned by Start if there is no Tarantool with a config storage.
	ErrNotSupported = errors.New("required Tarantool EE 3.3+")

	errNotReady = errors.New("the storage is not ready")

	//go:embed testdata/config.yaml
	configText string
	//go:embed testdata/state.lua
	askState string
	//go:embed testdata/cutoff.lua
	cutOff string
	//go:embed testdata/join.lua
	join string
)

// Cluster is a running config storage.
type Cluster struct {
	Instances []*Instance

	dir string
}

// Instance is an instance of a config storage.
type Instance struct {
	Name    string
	Address string

	dir     string
	process *exec.Cmd
}

// Start starts a config storage of the given size and waits until it has a
// leader and all the instances follow it.
func Start(ctx context.Context, size int) (*Cluster, error) {
	supported, err := test_helpers.IsTcsSupported()
	if !supported || err != nil {
		return nil, errors.Join(ErrNotSupported, err)
	}

	dir, err := os.MkdirTemp("", "tcstest-*")
	if err != nil {
		return nil, fmt.Errorf("failed to create a directory: %w", err)
	}

	cluster := &Cluster{Instances: nil, dir: dir}

	for idx := range size {
		address, err := freeAddress()
		if err != nil {
			cluster.Stop()

			return nil, err
		}

		cluster.Instances = append(cluster.Instances, &Instance{
			Name:    "instance-" + strconv.Itoa(idx+1),
			Address: address,
			dir:     dir,
			process: nil,
		})
	}

	err = cluster.start(ctx)
	if err != nil {
		cluster.Stop()

		return nil, err
	}

	return cluster, nil
}

// Endpoints returns the addresses of all the instances.
func (c *Cluster) Endpoints() []string {
	endpoints := make([]string, 0, len(c.Instances))
	for _, instance := range c.Instances {
		endpoints = append(endpoints, instance.Address)
	}

	return endpoints
}

// Others returns the instances but the given one.
func (c *Cluster) Others(instance *Instance) []*Instance {
	others := make([]*Instance, 0, len(c.Instances))

	for _, other := range c.Instances {
		if other != instance {
			others = append(others, other)
		}
	}

	return others
}

// WaitReady waits until the storage has a leader that all the instances follow
// and the storage works on each of them, and returns the leader.
func (c *Cluster) WaitReady(ctx context.Context) (*Instance, error) {
	return waitLeader(ctx, c.Instances, len(c.Instances))
}

// WaitLeader waits until one of the given instances is a leader that takes
// writes, and returns it.
func (c *Cluster) WaitLeader(ctx context.Context, instances []*Instance) (*Instance, error) {
	return waitLeader(ctx, instances, 1)
}

// CutOff stops the replication between the instance and the others, in both
// directions. The clients still reach all of them.
func (c *Cluster) CutOff(ctx context.Context, instance *Instance) error {
	for _, other := range c.Others(instance) {
		_, err := other.Eval(ctx, cutOff, []string{instance.Address})
		if err != nil {
			return err
		}
	}

	_, err := instance.Eval(ctx, cutOff, c.Endpoints())

	return err
}

// Join undoes CutOff.
func (c *Cluster) Join(ctx context.Context) error {
	for _, instance := range c.Instances {
		_, err := instance.Eval(ctx, join)
		if err != nil {
			return err
		}
	}

	return nil
}

// Stop kills the instances and removes their data.
func (c *Cluster) Stop() {
	for _, instance := range c.Instances {
		instance.Kill()
	}

	_ = os.RemoveAll(c.dir)
}

func (c *Cluster) start(ctx context.Context) error {
	config, err := os.OpenFile(filepath.Join(c.dir, "config.yaml"), os.O_CREATE|os.O_WRONLY, fileMode)
	if err != nil {
		return fmt.Errorf("failed to create the config: %w", err)
	}

	defer func() { _ = config.Close() }()

	err = template.Must(template.New("config").Parse(configText)).Execute(config, c)
	if err != nil {
		return fmt.Errorf("failed to write the config: %w", err)
	}

	for _, instance := range c.Instances {
		err = instance.Start()
		if err != nil {
			return err
		}
	}

	_, err = c.WaitReady(ctx)

	return err
}

// waitLeader waits until the storage works on the given number of the
// instances and one of them is a leader that takes writes.
func waitLeader(ctx context.Context, instances []*Instance, working int) (*Instance, error) {
	ctx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()

	for {
		var (
			leader *Instance
			ready  int
		)

		for _, instance := range instances {
			answer, err := instance.Eval(ctx, askState, working)
			if err != nil || len(answer) != 2 || answer[0] != true {
				continue
			}

			ready++

			if answer[1] == true {
				leader = instance
			}
		}

		if leader != nil && ready >= working {
			return leader, nil
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w%s", errNotReady, ctx.Err(), logs(instances))
		case <-time.After(pollInterval):
		}
	}
}

// Start starts the instance, again if it was killed.
func (i *Instance) Start() error {
	log, err := os.OpenFile(i.logPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, fileMode)
	if err != nil {
		return fmt.Errorf("failed to open the log: %w", err)
	}

	defer func() { _ = log.Close() }()

	binary := os.Getenv("TARANTOOL_BIN")
	if binary == "" {
		binary = "tarantool"
	}

	//nolint:gosec,noctx // The instance outlives the context of the start.
	process := exec.Command(binary, "--name", i.Name, "--config", "config.yaml")

	process.Dir = i.dir
	process.Stdout = log
	process.Stderr = log

	killWithParent(process)

	err = process.Start()
	if err != nil {
		return fmt.Errorf("failed to start %s: %w", i.Name, err)
	}

	i.process = process

	return nil
}

// Kill kills the instance and waits for its end.
func (i *Instance) Kill() {
	if i.process == nil {
		return
	}

	_ = i.process.Process.Kill()
	_ = i.process.Wait()
	i.process = nil
}

// Freeze stops the process of the instance: its connections are open, and it
// does not answer.
func (i *Instance) Freeze() error {
	return i.signal(syscall.SIGSTOP)
}

// Thaw lets a frozen instance go on.
func (i *Instance) Thaw() error {
	return i.signal(syscall.SIGCONT)
}

// Eval runs the code on the instance as an administrator.
func (i *Instance) Eval(ctx context.Context, code string, args ...any) ([]any, error) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()

	conn, err := tarantool.Connect(ctx, tarantool.NetDialer{ //nolint:exhaustruct
		Address:  i.Address,
		User:     admin,
		Password: Password,
	}, tarantool.Opts{}) //nolint:exhaustruct
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s: %w", i.Name, err)
	}

	defer func() { _ = conn.Close() }()

	answer, err := conn.Do(tarantool.NewEvalRequest(code).Args(append([]any{}, args...)).Context(ctx)).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to ask %s: %w", i.Name, err)
	}

	return answer, nil
}

func (i *Instance) signal(signal syscall.Signal) error {
	err := i.process.Process.Signal(signal)
	if err != nil {
		return fmt.Errorf("failed to send %s to %s: %w", signal, i.Name, err)
	}

	return nil
}

func (i *Instance) logPath() string {
	return filepath.Join(i.dir, i.Name+".log")
}

// logs returns the ends of the logs of the instances.
func logs(instances []*Instance) string {
	const tail = 2000

	var text strings.Builder

	for _, instance := range instances {
		log, err := os.ReadFile(instance.logPath())
		if err == nil {
			fmt.Fprintf(&text, "\n%s:\n%s", instance.Name, log[max(0, len(log)-tail):])
		}
	}

	return text.String()
}

func freeAddress() (string, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0") //nolint:noctx // It does not block.
	if err != nil {
		return "", fmt.Errorf("failed to find a free port: %w", err)
	}

	defer func() { _ = listener.Close() }()

	return listener.Addr().String(), nil
}
