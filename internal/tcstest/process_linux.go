package tcstest

import (
	"os/exec"
	"syscall"
)

// killWithParent makes the kernel kill the process when the test ends without a
// cleanup, by a panic or a timeout.
func killWithParent(process *exec.Cmd) {
	process.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL} //nolint:exhaustruct
}
