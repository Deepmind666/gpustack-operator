package gc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gpustack.ai/gpustack/pkg/modelartifact"
	"gpustack.ai/gpustack/pkg/modelmanager/store"
	"gpustack.ai/gpustack/pkg/utils/json"
	"gpustack.ai/gpustack/pkg/utils/stringx"
)

const tierFile = "model.bin"

func publishTierModel(t *testing.T, cache *store.Store, content string) string {
	t.Helper()
	manifest, err := modelartifact.NewManifest([]modelartifact.ManifestEntry{{
		Path: tierFile, Size: int64(len(content)), Digest: "sha256:" + stringx.SumBySHA256(content),
	}})
	require.NoError(t, err)
	hex := store.HexOf(manifest.Digest)
	attempt, err := cache.NewAttempt(hex)
	require.NoError(t, err)
	file, err := attempt.FilePath(tierFile)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, []byte(content), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(attempt.Dir(), "manifest.json"), json.MustMarshal(manifest), 0o644))
	require.NoError(t, attempt.Publish(store.Marker{
		Digest: manifest.Digest, SizeBytes: manifest.SizeBytes, FileCount: manifest.FileCount,
		PublishedTime: testNow.Add(-time.Hour),
	}))

	return hex
}

func TestCollectDemotesOnlyAfterVerifiedCopy(t *testing.T) {
	for _, tc := range []struct {
		name        string
		prepare     func(*testing.T, *testCache, *testCache, string)
		beforeCopy  func(*testing.T, *testCache, string, context.CancelFunc)
		offline     bool
		pinned      bool
		wantPrimary bool
		wantReplica bool
	}{
		{name: "copy then release", wantReplica: true},
		{
			name: "reuse a verified replica after reopening",
			prepare: func(t *testing.T, primary, secondary *testCache, hex string) {
				require.NoError(t, primary.store.CopyPublishedReplica(t.Context(), hex, secondary.store))
				secondary.base = 900
				reopened, err := store.Open(secondary.store.Root())
				require.NoError(t, err)
				secondary.store = reopened
			},
			wantReplica: true,
		},
		{
			name: "secondary too full for a copy",
			prepare: func(_ *testing.T, _, secondary *testCache, _ string) {
				secondary.base = 799
			},
			wantPrimary: true,
		},
		{
			name: "existing copy fails validation",
			prepare: func(t *testing.T, primary, secondary *testCache, hex string) {
				require.NoError(t, primary.store.CopyPublishedReplica(t.Context(), hex, secondary.store))
				file := filepath.Join(secondary.store.PublishedTree(hex), tierFile)
				require.NoError(t, os.Chmod(file, 0o644))
				require.NoError(t, os.WriteFile(file, []byte("BAD!"), 0o644))
			},
			wantPrimary: true, wantReplica: true,
		},
		{
			name: "cancellation retains primary",
			beforeCopy: func(_ *testing.T, _ *testCache, _ string, cancel context.CancelFunc) {
				cancel()
			},
			wantPrimary: true,
		},
		{
			name: "claim arriving during demotion retains primary",
			beforeCopy: func(t *testing.T, primary *testCache, hex string, _ context.CancelFunc) {
				primary.claim(t, hex)
			},
			wantPrimary: true, wantReplica: true,
		},
		{name: "secondary disappears before release", offline: true, wantPrimary: true, wantReplica: true},
		{name: "pinned model", pinned: true, wantPrimary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary, secondary := newTestCache(t, 798), newTestCache(t, 0)
			hex := publishTierModel(t, primary.store, "good")
			if tc.prepare != nil {
				tc.prepare(t, primary, secondary, hex)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			collector := primary.collector(nil, nil, map[string]bool{hex: tc.pinned})
			collector.Secondary = secondary.store
			calls := 0
			collector.SecondaryUsage = func() (Usage, error) {
				calls++
				if tc.offline && calls > 1 {
					return Usage{}, errors.New("secondary offline")
				}
				if tc.beforeCopy != nil && calls == 1 {
					tc.beforeCopy(t, primary, hex, cancel)
				}
				return secondary.usage()
			}
			result, err := collector.Collect(ctx)
			if ctx.Err() != nil {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantPrimary, primary.store.IsPublished(hex))
			assert.Equal(t, tc.wantReplica, secondary.store.IsPublished(hex))
			if tc.wantPrimary {
				assert.Zero(t, result.RemovedBytes)
				got, err := os.ReadFile(filepath.Join(primary.store.PublishedTree(hex), tierFile))
				require.NoError(t, err)
				assert.Equal(t, "good", string(got))
			} else {
				assert.EqualValues(t, 4, result.RemovedBytes)
				marker, err := secondary.store.ReadMarker(hex)
				require.NoError(t, err)
				require.NoError(t, secondary.store.VerifyReplica(t.Context(), hex, marker))
			}
		})
	}
}
