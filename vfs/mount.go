package vfs

// MountSpec is the secret-free description of a mount, safe to log.
type MountSpec struct {
	Point    string
	ReadOnly bool
	// NotIndexed makes index_file refuse files on this mount.
	NotIndexed bool
}
