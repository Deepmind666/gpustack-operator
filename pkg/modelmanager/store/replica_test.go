package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"gpustack.ai/gpustack/pkg/modelartifact"
	"gpustack.ai/gpustack/pkg/modelmanager/download"
	"gpustack.ai/gpustack/pkg/utils/json"
	"gpustack.ai/gpustack/pkg/utils/stringx"
)

func TestCopyPublishedReplica(t *testing.T) {
	const path, content = "weights/model.bin", "good"
	manifest, err := modelartifact.NewManifest([]modelartifact.ManifestEntry{{
		Path: path, Size: int64(len(content)), Digest: "sha256:" + stringx.SumBySHA256(content),
	}})
	require.NoError(t, err)
	hex := HexOf(manifest.Digest)
	listing, err := json.Marshal(map[string]any{"digest": manifest.Digest, "entries": manifest.Entries})
	require.NoError(t, err)
	publish := func(t *testing.T, original string) *Store {
		t.Helper()
		src := openTestStore(t)
		a, err := src.NewAttempt(hex)
		require.NoError(t, err)
		writeAttemptFile(t, a, path, original)
		require.NoError(t, writeFileSync(filepath.Join(a.Dir(), "manifest.json"), listing))
		require.NoError(t, a.Publish(Marker{Digest: manifest.Digest, FileCount: manifest.FileCount, SizeBytes: manifest.SizeBytes}))
		return src
	}

	src := publish(t, content)
	t.Run("verified copy excludes stale files", func(t *testing.T) {
		dst := openTestStore(t)
		partial, err := dst.NewAttempt(hex)
		require.NoError(t, err)
		writeAttemptFile(t, partial, "stale.bin", "partial")
		require.NoError(t, src.CopyPublishedReplica(t.Context(), hex, dst))
		assert.True(t, dst.IsPublished(hex))
		got, err := os.ReadFile(filepath.Join(dst.PublishedTree(hex), path))
		require.NoError(t, err)
		assert.Equal(t, content, string(got))
		assert.NoFileExists(t, filepath.Join(dst.PublishedTree(hex), "stale.bin"))
		assert.FileExists(t, dst.PublishedManifestPath(hex))
		assert.ErrorIs(t, src.CopyPublishedReplica(t.Context(), hex, dst), os.ErrExist)
	})
	t.Run("same-size source corruption", func(t *testing.T) {
		bad, dst := publish(t, "BAD!"), openTestStore(t)
		err := bad.CopyPublishedReplica(t.Context(), hex, dst)
		assert.Equal(t, download.ReasonIntegrityMismatch, download.ReasonOf(err))
		assert.True(t, bad.IsPublished(hex))
		assert.False(t, dst.IsPublished(hex))
	})
	collector, err := Open(src.Root())
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		fault   func(*os.File, context.CancelFunc) error
		wantErr error
	}{
		{"same-size staged corruption", func(f *os.File, _ context.CancelFunc) error {
			if err := f.Sync(); err != nil {
				return err
			}
			return os.WriteFile(f.Name(), []byte("BAD!"), workingFileMode)
		}, nil},
		{"canceled during copy", func(f *os.File, cancel context.CancelFunc) error {
			cancel()
			return f.Sync()
		}, context.Canceled},
		{"no space at sync", func(*os.File, context.CancelFunc) error { return unix.ENOSPC }, unix.ENOSPC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := openTestStore(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := src.copyPublishedReplica(ctx, hex, dst, func(f *os.File) error {
				removed, err := collector.RemoveUnreferenced(ctx, hex)
				require.NoError(t, err)
				require.False(t, removed)
				return tc.fault(f, cancel)
			})
			if tc.wantErr == nil {
				assert.Equal(t, download.ReasonIntegrityMismatch, download.ReasonOf(err))
			} else {
				assert.ErrorIs(t, err, tc.wantErr)
			}
			assert.False(t, dst.IsPublished(hex))
		})
	}
	require.True(t, src.IsPublished(hex))
	got, err := os.ReadFile(filepath.Join(src.PublishedTree(hex), path))
	require.NoError(t, err)
	require.Equal(t, content, string(got))
	removed, err := src.RemoveUnreferenced(t.Context(), hex)
	require.NoError(t, err)
	assert.True(t, removed, "the copy released its pin")
}
