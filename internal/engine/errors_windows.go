//go:build windows

package engine

import (
	"errors"
	"syscall"
)

func platformConnectionRefused(err error) bool {
	const wsaConnectionRefused syscall.Errno = 10061
	return errors.Is(err, wsaConnectionRefused)
}
