//go:build !windows

package engine

func platformConnectionRefused(error) bool {
	return false
}
