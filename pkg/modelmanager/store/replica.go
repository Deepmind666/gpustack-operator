package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"gpustack.ai/gpustack/pkg/modelartifact"
	"gpustack.ai/gpustack/pkg/modelmanager/download"
	"gpustack.ai/gpustack/pkg/utils/json"
)

// CopyPublishedReplica verifies a model tree against its published manifest and atomically
// publishes a copy in a distinct cache store. The source and its references remain in place.
// The caller owns the destination store and must coordinate other writers to the same root.
func (s *Store) CopyPublishedReplica(ctx context.Context, hex string, dst *Store) error {
	return s.copyPublishedReplica(ctx, hex, dst, (*os.File).Sync)
}

func (s *Store) copyPublishedReplica(ctx context.Context, hex string, dst *Store, syncFile func(*os.File) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dst == nil || !hexDigestPattern.MatchString(hex) {
		return fs.ErrInvalid
	}
	unlock, ok := dst.TryLockAttempt(hex)
	if !ok {
		return fmt.Errorf("cache replica %s has an active destination attempt", hex)
	}
	defer unlock()

	if _, err := os.Lstat(filepath.Dir(dst.PublishedTree(hex))); err == nil {
		return fs.ErrExist
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// Pin just this generation against GC. Closing the descriptor releases the pin even on process exit.
	generation, err := OpenDirNoFollow(filepath.Dir(s.PublishedTree(hex)))
	if err != nil {
		return err
	}
	defer func() { _ = generation.Close() }()
	if err := unix.Flock(int(generation.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
		return err
	}
	current, err := os.Lstat(generation.Name())
	if err != nil {
		return err
	}
	pinned, err := generation.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(current, pinned) {
		return fs.ErrNotExist
	}
	marker, err := s.ReadMarker(hex)
	if err != nil {
		return err
	}
	if HexOf(marker.Digest) != hex || (marker.Kind != "" && marker.Kind != MarkerKindModel) {
		return errors.New("the source marker does not identify a published model")
	}
	raw, manifest, err := s.replicaManifest(hex, marker)
	if err != nil {
		return err
	}
	srcTree, err := OpenSubdirNoFollow(generation, treeDir)
	if err != nil {
		return err
	}
	defer func() { _ = srcTree.Close() }()

	a, err := dst.newAttempt(hex, false)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, removeAllWritable(a.Dir()))
	}()
	for _, entry := range manifest.Entries {
		if err := a.stageReplicaFile(ctx, srcTree, entry, syncFile); err != nil {
			return fmt.Errorf("copy cache file %q: %w", entry.Path, err)
		}
	}
	// Reopen the staged paths after all writers close, not just the descriptors we wrote.
	staged, err := OpenDirNoFollow(filepath.Join(a.Dir(), treeDir))
	if err != nil {
		return err
	}
	defer func() { _ = staged.Close() }()
	for _, entry := range manifest.Entries {
		if err := verifyReplicaFile(ctx, staged, entry, nil); err != nil {
			return fmt.Errorf("verify staged file %q: %w", entry.Path, err)
		}
	}
	if err := writeFileSync(filepath.Join(a.Dir(), "manifest.json"), raw); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.Publish(marker)
}

func (s *Store) replicaManifest(hex string, marker Marker) ([]byte, modelartifact.Manifest, error) {
	var listing struct {
		Digest  string
		Kind    string
		Entries []modelartifact.ManifestEntry
	}
	raw, err := os.ReadFile(s.PublishedManifestPath(hex))
	if err != nil {
		return nil, modelartifact.Manifest{}, fmt.Errorf("read source manifest: %w", err)
	}
	if err := json.Unmarshal(raw, &listing); err != nil {
		return nil, modelartifact.Manifest{}, fmt.Errorf("parse source manifest: %w", err)
	}
	manifest, err := modelartifact.NewManifest(listing.Entries)
	if err != nil {
		return nil, modelartifact.Manifest{}, err
	}
	if listing.Digest != marker.Digest || manifest.Digest != marker.Digest ||
		manifest.SizeBytes != marker.SizeBytes || manifest.FileCount != marker.FileCount ||
		(listing.Kind != "" && listing.Kind != MarkerKindModel) {
		return nil, modelartifact.Manifest{}, errors.New("source manifest does not match the published marker")
	}
	return raw, manifest, nil
}

func (a *Attempt) stageReplicaFile(ctx context.Context, src *os.File, entry modelartifact.ManifestEntry, syncFile func(*os.File) error) error {
	path, err := a.FilePath(entry.Path)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), workingDirMode); err != nil {
		return err
	}
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, workingFileMode)
	if err != nil {
		return err
	}
	err = verifyReplicaFile(ctx, src, entry, out)
	if err == nil {
		err = syncFile(out)
	}
	return errors.Join(err, out.Close())
}

func verifyReplicaFile(ctx context.Context, root *os.File, entry modelartifact.ManifestEntry, dst io.Writer) error {
	f, size, err := OpenRelRegularSingleLink(root, entry.Path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if size != entry.Size {
		return fmt.Errorf("file size %d does not match manifest size %d", size, entry.Size)
	}
	r := io.LimitReader(f, size)
	if dst != nil {
		r = io.TeeReader(r, dst)
	}
	return download.VerifyContent(ctx, r, entry.Digest, entry.Size)
}
