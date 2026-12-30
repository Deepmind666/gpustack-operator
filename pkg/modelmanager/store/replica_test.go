package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gpustack.ai/gpustack/pkg/modelartifact"
	"gpustack.ai/gpustack/pkg/utils/json"
	"gpustack.ai/gpustack/pkg/utils/stringx"
)

func TestCopyPublishedReplica(t *testing.T) {
	for _, tc := range []struct {
		name     string
		edit     func(t *testing.T, ctx context.Context, cancel context.CancelFunc, src, dst *Store, hex string)
		wantCopy bool
	}{
		{name: "verified content", wantCopy: true},
		{name: "same-size corruption", edit: func(t *testing.T, _ context.Context, _ context.CancelFunc, src, _ *Store, hex string) {
			p := filepath.Join(src.PublishedTree(hex), "weights", "model.bin")
			require.NoError(t, os.Chmod(p, workingFileMode))
			require.NoError(t, os.WriteFile(p, []byte("BAD!"), workingFileMode))
		}},
		{name: "canceled", edit: func(_ *testing.T, _ context.Context, cancel context.CancelFunc, _, _ *Store, _ string) {
			cancel()
		}},
		{name: "resumes without stale files", wantCopy: true, edit: func(t *testing.T, _ context.Context, _ context.CancelFunc, _, dst *Store, hex string) {
			attempt, err := dst.NewAttempt(hex)
			require.NoError(t, err)
			writeAttemptFile(t, attempt, "stale.bin", "partial")
		}},
		{name: "destination write fails", edit: func(t *testing.T, _ context.Context, _ context.CancelFunc, _, dst *Store, hex string) {
			require.NoError(t, os.WriteFile(filepath.Join(dst.Root(), partialDir, hex), nil, workingFileMode))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst := openTestStore(t), openTestStore(t)
			const content = "good"
			manifest, err := modelartifact.NewManifest([]modelartifact.ManifestEntry{{
				Path: "weights/model.bin", Size: int64(len(content)), Digest: "sha256:" + stringx.SumBySHA256(content),
			}})
			require.NoError(t, err)
			hex := HexOf(manifest.Digest)
			attempt, err := src.NewAttempt(hex)
			require.NoError(t, err)
			writeAttemptFile(t, attempt, manifest.Entries[0].Path, content)
			listing, err := json.Marshal(map[string]any{"digest": manifest.Digest, "entries": manifest.Entries})
			require.NoError(t, err)
			require.NoError(t, writeFileSync(filepath.Join(attempt.Dir(), "manifest.json"), listing))
			require.NoError(t, attempt.Publish(Marker{Digest: manifest.Digest, FileCount: manifest.FileCount, SizeBytes: manifest.SizeBytes}))

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.edit != nil {
				tc.edit(t, ctx, cancel, src, dst, hex)
			}
			err = src.CopyPublishedReplica(ctx, hex, dst)
			assert.True(t, src.IsPublished(hex))
			if !tc.wantCopy {
				require.Error(t, err)
				assert.False(t, dst.IsPublished(hex))
				return
			}

			require.NoError(t, err)
			assert.True(t, dst.IsPublished(hex))
			got, err := os.ReadFile(filepath.Join(dst.PublishedTree(hex), "weights", "model.bin"))
			require.NoError(t, err)
			assert.Equal(t, content, string(got))
			assert.NoFileExists(t, filepath.Join(dst.PublishedTree(hex), "stale.bin"))
			assert.FileExists(t, dst.PublishedManifestPath(hex))
			assert.ErrorIs(t, src.CopyPublishedReplica(ctx, hex, dst), os.ErrExist)
		})
	}
}
