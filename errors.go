package tacklr

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Coarse categories for errors.Is. Wrap a specific message at the call
// site (fmt.Errorf("tool %q: %w", name, ErrNotFound)) instead of a
// sentinel per situation. Each is the sentinel of an ErrorKind.
//
// ErrCorrection is a model-facing tool failure: Error() is the correction
// the model should follow. Construct with Correction. ErrFailed is a
// service failure, which fails a side effect's whole call (Retry.FailOn).
// ErrNetwork is model.ErrNetwork: a transport failure, which a Retry runs
// again; mark one with model.Network.
var (
	ErrNotFound    = errors.New("not found")
	ErrInvalid     = errors.New("invalid")
	ErrFailed      = errors.New("failed")
	ErrCorrection  = errors.New("correction")
	ErrAuthExpired = mount.ErrAuthExpired
	ErrNetwork     = model.ErrNetwork
)

// correctionError is a model-facing tool failure. Error() is what the
// model sees (what failed and how to correct it). Unwrap is the cause.
type correctionError struct {
	msg   string
	cause error
}

func (e *correctionError) Error() string { return e.msg }

func (e *correctionError) Unwrap() error { return e.cause }

func (e *correctionError) Is(target error) bool { return target == ErrCorrection }

// Correction is cause with the model-facing text msg: Error() is msg, and
// errors.Is matches ErrCorrection and cause. An empty msg is cause's text,
// and a cause that is a correction already is kept as it is.
func Correction(cause error, msg string) error {
	if _, ok := errors.AsType[*correctionError](cause); ok {
		return cause
	}
	if msg = strings.TrimSpace(msg); msg == "" && cause != nil {
		msg = cause.Error()
	}
	return &correctionError{msg: msg, cause: cause}
}

// Correctionf is Correction with fmt.Sprintf.
func Correctionf(cause error, format string, args ...any) error {
	return Correction(cause, fmt.Sprintf(format, args...))
}
