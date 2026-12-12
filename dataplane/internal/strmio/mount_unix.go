//go:build unix

package strmio

import (
	"os"
	"syscall"
)

const SupportsFileBatches = true

func sameMount(a, b os.FileInfo) bool {
	return a.Sys().(*syscall.Stat_t).Dev == b.Sys().(*syscall.Stat_t).Dev
}
