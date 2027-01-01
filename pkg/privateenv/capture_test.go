package privateenv

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

// A pinned metadata fixture. No workload or filesystem access.
type captureFixture struct {
	before, after                         Observation
	input                                 []Change
	prepareErr, readErr, releaseErr       error
	cancel                                context.CancelFunc
	frozen, observed, read, bounded, wait bool
	releases                              int
}

func (f *captureFixture) Prepare(context.Context, Workload, SaveRequest) (Prepared, error) {
	f.frozen = true
	return f, f.prepareErr
}

func (f *captureFixture) Observe(context.Context) (Observation, error) {
	if f.observed {
		return f.after, nil
	}
	f.observed = true
	return f.before, nil
}

func (f *captureFixture) Changes(ctx context.Context) ([]Change, error) {
	f.read = true
	if f.wait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if f.cancel != nil {
		f.cancel()
	}
	return f.input, f.readErr
}

func (f *captureFixture) Release(ctx context.Context) error {
	_, f.bounded = ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return err
	}
	f.frozen = false
	f.releases++
	return f.releaseErr
}

func fixture(t *testing.T, r SaveRequest, input []Change) *captureFixture {
	t.Helper()
	o := Observation{
		Workload: Workload{Run: r.Run, PodUID: "pod"}, BaseDigest: r.BaseDigest, Architecture: r.Architecture,
		Revision: "pinned", PackagesIdle: true, CheckpointsIdle: true, Scope: testScope(t),
	}
	return &captureFixture{before: o, after: o, input: input}
}

func sampleDelta() []Change {
	return []Change{
		{Path: "/etc/tool.conf", Kind: "file", Mode: 0o640, UID: 1000, GID: 12, Digest: checksum([]byte("config"))},
		{Path: "/opt/tool", Kind: "directory", Mode: 0o755},
		{Path: "/opt/tool/start", Kind: "file", Mode: 0o755, Digest: checksum([]byte("program"))},
		{Path: "/usr/bin/old", Kind: "delete"},
		{Path: "/usr/bin/tool", Kind: "symlink", Target: "../../opt/tool/start", Mode: 0o777},
		{Path: "/var/lib/dpkg/status", Kind: "file", Mode: 0o644, Digest: checksum([]byte("package"))},
	}
}

func captureSet(t *testing.T, r SaveRequest, parent *Manifest, input []Change) ChangeSet {
	t.Helper()
	f := fixture(t, r, input)
	set, err := Capture(t.Context(), f, f.before.Workload, r, parent)
	require.NoError(t, err)
	f.checkRelease(t)
	return set
}

func TestCaptureMetadata(t *testing.T) {
	r := firstRequest()
	want := sampleDelta()
	raw := slices.Clone(want)
	for _, name := range []string{"/personal/item", "/run/secret", "/opt/data/item", "/etc/key", "/dev/gpu", "/etc/mounted.conf"} {
		raw = append(raw, Change{Path: name, Kind: "file"})
	}
	slices.Reverse(raw)
	set := captureSet(t, r, nil, raw)
	raw[len(raw)-1].Mode++
	set.Entries()[0].Mode++
	require.Equal(t, want, set.Entries())
	require.Equal(t, set.Manifest(), captureSet(t, r, nil, want).Manifest())
	want[0].Mode++
	require.NotEqual(t, set.Manifest(), captureSet(t, r, nil, want).Manifest())
}

func TestCaptureCleanup(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*captureFixture)
		read bool
		want error
	}{
		{"busy prepare", func(f *captureFixture) { f.prepareErr = ErrBusy }, false, ErrBusy},
		{"partial prepare", func(f *captureFixture) { f.prepareErr = ErrUnavailable }, false, ErrUnavailable},
		{"package transaction", func(f *captureFixture) { f.before.PackagesIdle = false }, false, ErrBusy},
		{"checkpoint write", func(f *captureFixture) { f.before.CheckpointsIdle = false }, false, ErrBusy},
		{"old run", func(f *captureFixture) { f.before.RunID = f.before.EnvironmentID }, false, ErrIncompatible},
		{"other Pod", func(f *captureFixture) { f.before.PodUID = "other" }, false, ErrIncompatible},
		{"wrong base", func(f *captureFixture) { f.before.BaseDigest = checksum(nil) }, false, ErrIncompatible},
		{"missing scope", func(f *captureFixture) { f.before.Scope = Scope{} }, false, ErrIncompatible},
		{"mount drift", func(f *captureFixture) { f.after.Scope = Scope{[]string{"/personal"}} }, true, ErrBusy},
		{"write during capture", func(f *captureFixture) { f.after.Revision = "changed" }, true, ErrBusy},
		{"writer resumed", func(f *captureFixture) { f.after.CheckpointsIdle = false }, true, ErrBusy},
		{"read failed", func(f *captureFixture) { f.readErr = ErrUnavailable }, true, ErrUnavailable},
		{"release failed", func(f *captureFixture) { f.releaseErr = ErrUnavailable }, true, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := firstRequest()
			f := fixture(t, r, []Change{})
			work := f.before.Workload
			tc.edit(f)
			set, err := Capture(t.Context(), f, work, r, nil)
			if !errors.Is(err, tc.want) || set.Manifest() != (Manifest{}) || f.read != tc.read {
				t.Fatalf("unexpected capture: %+v, %v, read %v", set, err, f.read)
			}
			f.checkRelease(t)
		})
	}
}

func (f *captureFixture) checkRelease(t *testing.T) {
	t.Helper()
	require.Equal(t, 1, f.releases)
	require.False(t, f.frozen)
	require.True(t, f.bounded)
}

func TestCaptureCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, timeout := range []bool{true, false} {
			ctx, cancel := context.WithCancel(t.Context())
			r := firstRequest()
			f := fixture(t, r, []Change{})
			f.wait, f.cancel = timeout, cancel
			_, err := Capture(ctx, f, f.before.Workload, r, nil)
			cancel()
			require.ErrorIs(t, err, ErrCanceled)
			f.checkRelease(t)
			_, err = Capture(ctx, f, f.before.Workload, r, nil)
			require.ErrorIs(t, err, ErrCanceled)
			f.checkRelease(t)
			f.wait, f.cancel = false, nil
			_, err = Capture(t.Context(), f, f.before.Workload, r, nil)
			require.NoError(t, err)
			require.Equal(t, 2, f.releases)
		}
	})
}

func TestUnsafeDelta(t *testing.T) {
	for name, input := range map[string][]Change{
		"missing":           nil,
		"alias":             {{Path: "/opt/../etc/key", Kind: "delete"}},
		"device":            {{Path: "/opt/node", Kind: "device"}},
		"missing blob":      {{Path: "/opt/start", Kind: "file"}},
		"ancestor deletion": {{Path: "/opt", Kind: "delete"}},
		"secret link":       {{Path: "/etc/link", Kind: "symlink", Target: "key"}},
		"overlap":           {{Path: "/a/b", Kind: "delete"}, {Path: "/a", Kind: "symlink", Target: "/tmp"}},
		"duplicate":         {{Path: "/a", Kind: "delete"}, {Path: "/a", Kind: "directory"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := firstRequest()
			f := fixture(t, r, input)
			if _, err := Capture(t.Context(), f, f.before.Workload, r, nil); err == nil || f.frozen || f.releases != 1 {
				t.Fatalf("unsafe capture: %v, frozen %v", err, f.frozen)
			}
		})
	}
}
