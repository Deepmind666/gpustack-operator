package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"gpustack.ai/gpustack/pkg/modelartifact"
	"gpustack.ai/gpustack/pkg/modelmanager/download"
	"gpustack.ai/gpustack/pkg/utils/json"
)

// CopyPublishedReplica verifies a model tree against its published manifest and atomically
// publishes a copy in a distinct cache store. The source and its references remain in place.
// The caller owns the destination store and must coordinate other writers to the same root.
func (s *Store) CopyPublishedReplica(ctx context.Context, hex string, dst *Store) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !hexDigestPattern.MatchString(hex) {
		return fs.ErrInvalid
	}
	if dst == nil {
		return errors.New("destination cache store is required")
	}
	unlock, ok := dst.TryLockAttempt(hex)
	if !ok {
		return fmt.Errorf("cache replica %s has an active destination attempt", hex)
	}
	defer unlock()

	if _, err := os.Lstat(filepath.Dir(dst.PublishedTree(hex))); !errors.Is(err, fs.ErrNotExist) {
		if err == nil {
			return fs.ErrExist
		}
		return err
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
	srcTree, err := OpenDirNoFollow(s.PublishedTree(hex))
	if err != nil {
		return err
	}
	defer func() { _ = srcTree.Close() }()

	a, err := dst.NewAttempt(hex)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, removeAllWritable(a.Dir()))
	}()
	// A restarted copy may inherit partial files. Only the verified manifest belongs in this copy.
	tree := filepath.Join(a.Dir(), treeDir)
	if err := removeAllWritable(tree); err != nil {
		return err
	}
	if err := os.Mkdir(tree, workingDirMode); err != nil {
		return err
	}
	for _, entry := range manifest.Entries {
		if err := copyReplicaFile(ctx, srcTree, a, entry); err != nil {
			return fmt.Errorf("copy cache file %q: %w", entry.Path, err)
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

func copyReplicaFile(ctx context.Context, src *os.File, a *Attempt, entry modelartifact.ManifestEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, size, err := OpenRelRegularSingleLink(src, entry.Path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if size != entry.Size {
		return fmt.Errorf("file size %d does not match manifest size %d", size, entry.Size)
	}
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
	err = download.VerifyContent(ctx, io.TeeReader(io.LimitReader(f, size), out), entry.Digest, entry.Size)
	return errors.Join(err, out.Close())
}
