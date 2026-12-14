//go:build !unix

package strmio

import "os"

// Leave file operations to Python on hosts without a Unix device identifier.
const SupportsFileBatches = false

func sameMount(a, b os.FileInfo) bool { return false }
