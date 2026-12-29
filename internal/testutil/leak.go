// Package testutil holds helpers shared by the test suites.
package testutil

import (
	"runtime"
	"testing"
	"time"
)

// WaitFor polls cond every millisecond until it returns true or timeout
// elapses, and reports the final result.
func WaitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return cond()
}

// CheckNoLeaks fails t if the goroutine count does not return to baseline
// within three seconds, dumping all stacks.
func CheckNoLeaks(t testing.TB, baseline int) {
	t.Helper()
	if !WaitFor(3*time.Second, func() bool { return runtime.NumGoroutine() <= baseline }) {
		buf := make([]byte, 1<<16)
		buf = buf[:runtime.Stack(buf, true)]
		t.Fatalf("goroutine leak: baseline=%d now=%d\n%s", baseline, runtime.NumGoroutine(), buf)
	}
}

// NoLeaks records the current goroutine count and registers a cleanup that
// asserts it is restored. Register it BEFORE starting servers/clients so
// their own cleanups (run LIFO) execute first.
func NoLeaks(t testing.TB) {
	t.Helper()
	baseline := runtime.NumGoroutine()
	t.Cleanup(func() { CheckNoLeaks(t, baseline) })
}
