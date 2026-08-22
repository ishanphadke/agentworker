//go:build unix

package tools

import (
	"io/fs"
	"syscall"
)

// documentLinkCount reports how many names the file has, and whether the
// platform could say. See checkNoHardLink for what the answer is used for.
func documentLinkCount(info fs.FileInfo) (uint64, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return uint64(st.Nlink), true
}
