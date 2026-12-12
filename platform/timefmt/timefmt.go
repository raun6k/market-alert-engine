// Package timefmt converts between API timestamps and Unix nanoseconds, the
// form in which times are stored and compared.
package timefmt

import (
	"fmt"
	"time"
)

var (
	minTime = time.Unix(0, -1<<63)
	maxTime = time.Unix(0, 1<<63-1)
)

// Format renders nanoseconds as RFC 3339 in UTC with 3, 6 or 9 decimals.
// Trimmed fractions such as ".48Z" are valid RFC 3339, but many parsers reject
// them.
func Format(ns int64) string {
	layout := "2006-01-02T15:04:05.000000000Z"
	switch {
	case ns%int64(time.Millisecond) == 0:
		layout = "2006-01-02T15:04:05.000Z"
	case ns%int64(time.Microsecond) == 0:
		layout = "2006-01-02T15:04:05.000000Z"
	}
	return time.Unix(0, ns).UTC().Format(layout)
}

// Parse reads an RFC 3339 time.
func Parse(s string) (int64, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, fmt.Errorf("%q is not an RFC 3339 time such as \"2026-12-12T15:00:00.480Z\"", s)
	}
	if t.Before(minTime) || t.After(maxTime) {
		return 0, fmt.Errorf("%q is outside the supported years 1678 to 2262", s)
	}
	return t.UnixNano(), nil
}
