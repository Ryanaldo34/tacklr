package vfs

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Sentinel errors for mount-table and path I/O outcomes. Their text is
// what a tool's model reads. Never wrap sentinels in sentinels.
var (
	ErrInvalidPath  = errors.New("invalid path")
	ErrNotMounted   = errors.New("not mounted")
	ErrNotSupported = errors.New("not supported")
	ErrReadOnly     = errors.New("read-only mount")
	ErrNotExist     = errors.New("not found")
	ErrNotDir       = errors.New("not a directory")
	ErrIsDir        = errors.New("is a directory")
	ErrExist        = errors.New("already exists")
	ErrNotEmpty     = errors.New("directory not empty")
	ErrAuthExpired  = mount.ErrAuthExpired
	ErrAmbiguous    = errors.New("ambiguous path")
	ErrPermission   = errors.New("permission denied")

	ErrNoCodec = errors.New("no codec for media type")
	// ErrAlreadyRegistered is a codec for a media type that has one.
	ErrAlreadyRegistered = errors.New("media type already registered")
	ErrTooLarge          = errors.New("file too large")
)

// StatusErr is the vfs error of an API reply with HTTP status status
// whose error is err: 403 is ErrPermission with err's message, 404
// ErrNotExist and 409 (a name that is taken) ErrExist. Any other status,
// a 401 included, is err itself: the 401 of a service's credential is an
// error like any other, while the REST clients of a user's folders make
// theirs ErrAuthExpired. The REST clients and the S3 and Blob adapters map
// their replies with it.
func StatusErr(status int, err error) error {
	switch status {
	case http.StatusForbidden:
		return fmt.Errorf("%w: %w", ErrPermission, err)
	case http.StatusNotFound:
		return ErrNotExist
	case http.StatusConflict:
		return ErrExist
	default:
		return err
	}
}
