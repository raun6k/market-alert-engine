// Package fault defines the errors that callers of the API can act on. Any
// other error is internal and is never shown to a client.
package fault

import (
	"errors"
	"fmt"
)

// Kind says who has to act on an error.
type Kind int

const (
	// Invalid means the request must change before it can succeed.
	Invalid Kind = iota + 1
	// NotFound means the named resource does not exist for this user.
	NotFound
	// Unavailable means market data could not be fetched; retrying may work.
	Unavailable
)

// Error is safe to show to a client.
type Error struct {
	Kind    Kind
	Message string
}

func (e *Error) Error() string { return e.Message }

// Invalidf reports a problem with the request.
func Invalidf(format string, args ...any) error {
	return &Error{Kind: Invalid, Message: fmt.Sprintf(format, args...)}
}

// NotFoundf reports a missing resource.
func NotFoundf(format string, args ...any) error {
	return &Error{Kind: NotFound, Message: fmt.Sprintf(format, args...)}
}

// Unavailablef reports data that cannot be fetched at the moment.
func Unavailablef(format string, args ...any) error {
	return &Error{Kind: Unavailable, Message: fmt.Sprintf(format, args...)}
}

// Is reports whether err carries the given kind.
func Is(err error, kind Kind) bool {
	e, ok := errors.AsType[*Error](err)
	return ok && e.Kind == kind
}
