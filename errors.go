package tacklr

import (
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// Coarse categories for errors.Is. Wrap a specific message at the call
// site (fmt.Errorf("tool %q: %w", name, ErrNotFound)) instead of a
// sentinel per situation. Each is the sentinel of an ErrorKind, and keeps
// it across the link to the engine.
//
// ErrCorrection is a model-facing tool failure: Error() is the correction
// the model should follow. Construct with Correction. ErrFailed is a
// service failure, which fails a side effect's whole call (Retry.FailOn).
// ErrNetwork is a transport failure, which a Retry runs again; mark one
// with Network.
var (
	ErrNotFound   = fault.ErrNotFound
	ErrInvalid    = fault.ErrInvalid
	ErrFailed     = fault.ErrFailed
	ErrCorrection = fault.ErrCorrection
	ErrNetwork    = fault.ErrNetwork
)

// Correction is cause with the model-facing text msg: Error() is msg, and
// errors.Is matches ErrCorrection and cause.
func Correction(cause error, msg string) error {
	return fault.Correction(cause, msg)
}

// Correctionf is Correction with fmt.Sprintf.
func Correctionf(cause error, format string, args ...any) error {
	return fault.Correctionf(cause, format, args...)
}

// Network marks err as a transport failure (ErrNetwork). The text stays
// err.Error().
func Network(err error) error {
	return fault.Network(err)
}
