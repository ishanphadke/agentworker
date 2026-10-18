// Package textlimit bounds untrusted text before it is stored. It is a
// leaf: it imports nothing from internal/, so internal/engine and
// internal/observability can both use it without either importing the
// other, and the two cut error text one way.
package textlimit

import "unicode/utf8"

// MaxBytes bounds a stored error message, Marker included. Two kilobytes
// holds the whole of every error agentworker produces itself and the
// useful head of a server's, which is where a message that says what to do
// differently puts it.
const MaxBytes = 2048

// Marker ends a message Truncate cut, so a reader can tell a cut message
// from a short one.
const Marker = " [truncated]"

// Truncate cuts msg to MaxBytes, keeping whole runes so a cut never splits
// a character in two, and ends a cut message with Marker. A message within
// the limit comes back unchanged.
func Truncate(msg string) string {
	if len(msg) <= MaxBytes {
		return msg
	}
	cut := MaxBytes - len(Marker)
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut] + Marker
}
