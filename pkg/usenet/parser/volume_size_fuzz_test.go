package parser

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
)

// headerSource serves the yEnc header of every article it knows about.
type headerSource map[string]nntp.YencMetadata

func (s headerSource) Header(_ context.Context, messageID string, _ int) (*nntp.YencMetadata, error) {
	metadata, ok := s[messageID]
	if !ok {
		return nil, fmt.Errorf("unknown article %q", messageID)
	}
	return &metadata, nil
}

func (s headerSource) Body(context.Context, string) ([]byte, error) {
	return nil, fmt.Errorf("bodies are not served")
}
func (s headerSource) Stat(context.Context, string) error { return nil }
func (s headerSource) IsAvailable(string) bool            { return true }
func (s headerSource) Metrics() ArticleMetrics            { return ArticleMetrics{} }

// FuzzArchiveVolumesKeepTheirPostedSize states that an archive made of equal
// volumes and a final volume no larger than them is mapped at its exact posted
// size, whatever file numbers the poster put in the subjects. Some posters use
// random numbers, so those say nothing about which volume is the final one.
func FuzzArchiveVolumesKeepTheirPostedSize(f *testing.F) {
	for format := range uint8(4) {
		f.Add(uint64(format), uint8(14), uint32(14_300_000), uint32(7_900_000), format, false)
		f.Add(uint64(format), uint8(3), uint32(2_000_000), uint32(1_999_999), format, true)
	}

	f.Fuzz(func(t *testing.T, seed uint64, extraVolumes uint8, fullSize, finalSize uint32, format uint8, sameNumbers bool) {
		const articleSize = int64(768_000)
		count := 2 + int(extraVolumes%30)
		full := 1 + int64(fullSize%20_000_000)
		final := 1 + int64(finalSize)%full

		var (
			groupType storage.NZBFileType
			name      func(volume int) string
		)
		switch format % 4 {
		case 0:
			groupType = storage.NZBFileTypeRar
			name = func(volume int) string { return fmt.Sprintf("show.part%d.rar", volume+1) }
		case 1:
			groupType = storage.NZBFileTypeRar
			name = func(volume int) string {
				if volume == 0 {
					return "show.rar"
				}
				return fmt.Sprintf("show.r%02d", volume-1)
			}
		case 2:
			groupType = storage.NZBFileTypeZip
			name = func(volume int) string {
				if volume == count-1 {
					return "show.zip"
				}
				return fmt.Sprintf("show.z%02d", volume+1)
			}
		default:
			groupType = storage.NZBFileTypeSevenZip
			name = func(volume int) string { return fmt.Sprintf("show.7z.%03d", volume+1) }
		}

		rng := rand.New(rand.NewPCG(seed, 0))
		numbers := rng.Perm(count)
		source := headerSource{}
		posted := make(map[string]int64, count)
		files := make([]manifest.File, 0, count)
		for volume := range count {
			size := full
			if volume == count-1 {
				size = final
			}
			file := manifest.File{Filename: name(volume), Number: numbers[volume] + 1}
			if sameNumbers {
				file.Number = 1
			}
			posted[file.Filename] = size
			for begin := int64(0); begin < size; begin += articleSize {
				part := len(file.Segments) + 1
				decoded := min(articleSize, size-begin)
				id := fmt.Sprintf("%d-%d@test", volume, part)
				source[id] = nntp.YencMetadata{Size: size, Part: int64(part), Begin: begin + 1, End: begin + decoded, PartSize: decoded}
				file.Segments = append(file.Segments, manifest.Segment{Number: part, MessageID: id, Bytes: decoded})
			}
			files = append(files, file)
		}
		rng.Shuffle(count, func(i, j int) { files[i], files[j] = files[j], files[i] })

		group := &FileGroup{BaseName: "show", Type: groupType, Files: files}
		parser := NewParserWithSource(source, 1, zerolog.Nop())
		if err := parser.enrichGroupWithFileInfo(t.Context(), group); err != nil {
			t.Fatalf("enrich group: %v", err)
		}
		_, volumes, _, err := buildBaseSegments(group)
		if err != nil {
			t.Fatalf("build segments: %v", err)
		}
		if len(volumes) != count {
			t.Fatalf("mapped %d volumes, posted %d", len(volumes), count)
		}
		for _, volume := range volumes {
			if volume.Size != posted[volume.Name] {
				t.Errorf("%s mapped as %d bytes, posted as %d", volume.Name, volume.Size, posted[volume.Name])
			}
		}
		if last := volumes[len(volumes)-1].Name; last != name(count-1) {
			t.Errorf("final volume is %s, want %s", last, name(count-1))
		}
	})
}

// FuzzSameNamedVolumesFollowTheirNumber states that files whose names cannot
// tell them apart are put in file number order, whatever order they arrive in.
func FuzzSameNamedVolumesFollowTheirNumber(f *testing.F) {
	for seed := range uint64(4) {
		f.Add(seed, uint8(12), "0a1b2c3d4e5f")
	}

	f.Fuzz(func(t *testing.T, seed uint64, count uint8, name string) {
		numbers := rand.New(rand.NewPCG(seed, 0)).Perm(int(count))
		for _, groupType := range []storage.NZBFileType{
			storage.NZBFileTypeRar, storage.NZBFileTypeZip, storage.NZBFileTypeSevenZip, storage.NZBFileTypeMedia,
		} {
			group := &FileGroup{Type: groupType}
			for _, number := range numbers {
				group.Files = append(group.Files, manifest.File{Filename: name, Number: number})
			}
			sortVolumes(group)
			for want, file := range group.Files {
				if file.Number != want {
					t.Fatalf("%v: position %d holds file number %d", groupType, want, file.Number)
				}
			}
		}
	})
}
