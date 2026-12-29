package scanner

import (
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Backoff returns exponential backoff with full jitter.
func Backoff(base, max time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	if max <= 0 {
		max = 30 * time.Second
	}
	if attempt < 0 {
		attempt = 0
	}
	shift := attempt
	if shift > 30 {
		shift = 30
	}
	d := time.Duration(float64(base) * math.Pow(2, float64(shift)))
	if d <= 0 || d > max {
		d = max
	}
	if d <= 1 {
		return d
	}
	return time.Duration(rand.Int63n(int64(d)))
}

// ParseRetryAfter parses HTTP Retry-After (delta-seconds or HTTP-date).
func ParseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			secs = 0
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}
