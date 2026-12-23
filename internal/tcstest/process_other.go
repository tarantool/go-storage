//go:build !linux

package tcstest

import "os/exec"

func killWithParent(_ *exec.Cmd) {}
