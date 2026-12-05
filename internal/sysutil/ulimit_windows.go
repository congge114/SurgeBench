//go:build windows

package sysutil

// CheckUlimit is a no-op on Windows.
func CheckUlimit(targetVUs int) (string, error) {
	return "", nil
}
