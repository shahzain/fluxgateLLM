//go:build windows

package loadgen

import (
	"syscall"
)

func setRcvBuf(c syscall.RawConn, n int) {
	_ = c.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, n)
	})
}
