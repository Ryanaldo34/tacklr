package vfs

import (
	"fmt"
	"net/url"
	"path"
	"strings"
)

// CleanPath requires an absolute virtual path with no backslash or NUL.
// It returns path.Clean(s).
func CleanPath(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" || !path.IsAbs(s) || strings.ContainsAny(s, "\\\x00") {
		return "", ErrInvalidPath
	}
	return path.Clean(s), nil
}

// validSegment refuses s unless it is one path segment: not empty, "." or
// "..", and no slash, backslash or NUL.
func validSegment(s string) error {
	if s == "" || s == "." || s == ".." || strings.ContainsAny(s, "/\\\x00") {
		return fmt.Errorf("%w: %q is not one path segment", ErrInvalidPath, s)
	}
	return nil
}

// sessionDir is the one host directory name of a session: its id with
// slashes escaped, since a child session's id has them.
func sessionDir(id string) (string, error) {
	dir := url.PathEscape(id)
	return dir, validSegment(dir)
}
