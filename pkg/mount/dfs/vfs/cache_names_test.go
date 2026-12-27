package vfs

import (
	"context"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	appconfig "github.com/sirrobot01/decypharr/internal/config"
	dfsconfig "github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// TestCacheItemsMatchDiskScanForAnyNameLength: whatever the length of the mount
// names, a cache item can be created, and the disk scan finds that same item as
// open. If the scan missed it, eviction could delete a file that is being read.
func TestCacheItemsMatchDiskScanForAnyNameLength(t *testing.T) {
	const size = int64(4096)
	rng := rand.New(rand.NewPCG(1, 2))
	alphabet := []string{"a", "Z", ".", " ", "[", "{", "é", "氷"}
	name := func() string {
		var b strings.Builder
		b.WriteString("n")
		for want := 1 + rng.IntN(400); b.Len() < want; {
			b.WriteString(alphabet[rng.IntN(len(alphabet))])
		}
		return b.String()
	}

	for i := range 60 {
		entryName, filename := name(), name()+".mkv"
		backend := &persistedNZBBackend{entry: &storage.Entry{
			Name:     entryName,
			InfoHash: "names",
			Protocol: appconfig.ProtocolNZB,
			Files:    map[string]*storage.File{filename: {Name: filename, Size: size}},
		}}
		cfg := dfsconfig.DefaultFuseConfig()
		cfg.CacheDir = t.TempDir()
		cfg.CacheCleanupInterval = time.Hour
		cache, err := NewCache(context.Background(), backend, cfg)
		if err != nil {
			t.Fatal(err)
		}
		cache.logger = zerolog.Nop()

		item, err := cache.GetItem(entryName, filename, size)
		if err != nil {
			t.Fatalf("case %d: entry %d bytes, file %d bytes: %v", i, len(entryName), len(filename), err)
		}
		if !item.Open() {
			t.Fatalf("case %d: item could not be opened", i)
		}
		item.markMetadataDirty()
		item.flushMetadata(true)
		scan := cache.scanDiskCandidates()
		if len(scan.candidates) != 1 || !scan.candidates[0].inMap || scan.candidates[0].opens != 1 {
			t.Fatalf("case %d: scan does not match the open item: %+v", i, scan)
		}
		item.Release()
		_ = cache.Close()
	}
}
