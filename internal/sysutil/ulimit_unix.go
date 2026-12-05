//go:build !windows

package sysutil

import (
	"fmt"
	"syscall"
)

// CheckUlimit warns when the open-file limit may be too low for the target VUs.
func CheckUlimit(targetVUs int) (string, error) {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return "", err
	}
	needed := uint64(max(targetVUs, 0)) + 256
	if uint64(limit.Cur) < needed {
		return fmt.Sprintf("open-file limit is %d, below the recommended %d for %d VUs. Raise it with ulimit -n 65535.", limit.Cur, needed, targetVUs), nil
	}
	return "", nil
}
