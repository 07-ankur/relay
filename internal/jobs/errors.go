package jobs

import "errors"

// permanentError marks an error that trying again will not fix,
// like a bad payload. The worker sends such jobs straight to the
// dead-letter queue instead of retrying them.
type permanentError struct {
	err error
}

func (e permanentError) Error() string { return e.err.Error() }

// Unwrap lets errors.Is and errors.As look at the error inside.
func (e permanentError) Unwrap() error { return e.err }

// Permanent wraps err to say "don't retry this".
func Permanent(err error) error {
	return permanentError{err: err}
}

// IsPermanent reports whether err, or any error it wraps, was made by Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}