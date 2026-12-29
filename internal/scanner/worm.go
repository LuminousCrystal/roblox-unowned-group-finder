package scanner

import (
	"fmt"
	"strings"
)

// wormBar draws a progress line with a worm crawling left to right.
func wormBar(n, total int64, frame int) string {
	const width = 26
	heads := []string{`/\o`, `__o`} // two frames so it wiggles
	frac := float64(n) / float64(total)
	pos := int(frac * float64(width-3))
	return fmt.Sprintf("%s\x1b[32m%s\x1b[0m\x1b[90m%s\x1b[0m %3.0f%%",
		strings.Repeat("_", pos), heads[frame%2],
		strings.Repeat("·", width-3-pos), frac*100)
}
