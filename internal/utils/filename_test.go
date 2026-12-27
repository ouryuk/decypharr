package utils

import (
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

// FuzzBoundFileName states what callers rely on: every component fits, names
// that already fit are untouched, bounding is idempotent (the cache scan bounds
// names it reads back from disk), and distinct names do not collide.
func FuzzBoundFileName(f *testing.F) {
	f.Add("Show.S01E01.mkv", "Show.S01E02.mkv", uint8(0))
	f.Add(strings.Repeat("a", 251)+".mkv", strings.Repeat("a", 252)+".mkv", uint8(5))
	f.Add(strings.Repeat("氷", 120), strings.Repeat("氷", 121), uint8(0))
	f.Add("Show H.264 {"+strings.Repeat("ja,en;", 60)+"}", "x/"+strings.Repeat("b", 300), uint8(9))

	f.Fuzz(func(t *testing.T, a, b string, reserve uint8) {
		limit := MaxFileNameBytes - int(reserve%64)
		got := BoundFileName(a, limit)

		fits := true
		for _, part := range strings.Split(a, "/") {
			fits = fits && len(part) <= limit
		}
		if fits && got != a {
			t.Fatalf("name that fits changed: %q -> %q", a, got)
		}
		for _, part := range strings.Split(got, "/") {
			if len(part) > limit {
				t.Fatalf("component is %d bytes, limit %d", len(part), limit)
			}
		}
		if strings.Count(got, "/") != strings.Count(a, "/") {
			t.Fatalf("path depth changed: %q -> %q", a, got)
		}
		if again := BoundFileName(got, limit); again != got {
			t.Fatalf("not idempotent: %q -> %q", got, again)
		}
		if utf8.ValidString(a) && !utf8.ValidString(got) {
			t.Fatalf("produced invalid UTF-8: %q", got)
		}
		if ext := filepath.Ext(a); len(ext) <= maxKeptExtension && utf8.ValidString(ext) && filepath.Ext(got) != ext {
			t.Fatalf("extension %q became %q", ext, filepath.Ext(got))
		}
		if a != b && got == BoundFileName(b, limit) && !(fits && got == a && len(b) > limit) {
			t.Fatalf("collision: %q and %q -> %q", a, b, got)
		}
	})
}
