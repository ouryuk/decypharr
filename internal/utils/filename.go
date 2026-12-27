package utils

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

// MaxFileNameBytes is the longest single path component that common Linux
// filesystems (ext4, xfs, btrfs) accept. FUSE mounts allow longer names, so a
// release can be listed on the mount and still be impossible to create on disk.
const MaxFileNameBytes = 255

// maxKeptExtension bounds the suffix treated as a file extension. Release names
// contain dots, so filepath.Ext can return most of the name.
const maxKeptExtension = 10

// BoundFileName returns name unchanged when each of its path components fits in
// limit bytes. A longer component is cut and gets a hash of its full value, so
// distinct names stay distinct and the result is stable across calls. A short
// extension is kept. limit must leave room for the hash and the extension.
func BoundFileName(name string, limit int) string {
	if len(name) <= limit {
		return name
	}
	parts := strings.Split(name, "/")
	for i, part := range parts {
		parts[i] = boundComponent(part, limit)
	}
	return strings.Join(parts, "/")
}

func boundComponent(name string, limit int) string {
	if len(name) <= limit {
		return name
	}
	ext := filepath.Ext(name)
	if len(ext) > maxKeptExtension || !utf8.ValidString(ext) {
		ext = ""
	}
	sum := sha256.Sum256([]byte(name))
	suffix := "~" + hex.EncodeToString(sum[:8]) + ext

	cut := max(limit-len(suffix), 0)
	// Do not split a multi-byte character.
	for back := 0; back < utf8.UTFMax && cut > 0 && !utf8.RuneStart(name[cut]); back++ {
		cut--
	}
	return name[:cut] + suffix
}
