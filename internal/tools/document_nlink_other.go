//go:build !unix

package tools

import "io/fs"

// documentLinkCount cannot count names on a platform whose FileInfo does
// not carry a link count, and says so rather than guessing one. Refusing
// every file because the count is unavailable would leave the tool unable
// to read anything at all there.
func documentLinkCount(fs.FileInfo) (uint64, bool) {
	return 0, false
}
