package privateenv

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Workload binds a boot to the expected main container's Pod.
type Workload struct {
	Run
	PodUID string
}

// Observation reports the pinned root and mount inventory. Revision must
// change on writes or mount changes, even if a writer is idle again.
type Observation struct {
	Workload
	BaseDigest, Architecture, Revision string
	PackagesIdle, CheckpointsIdle      bool
	Scope                              Scope
}

// Preparer pins a consistent view of one main container. The revision must
// come from a real runtime fence, such as a frozen cgroup or a pinned
// overlay upper; a single syncfs flush does not freeze writers. Return a
// lease even on partial failure if cleanup is needed. Never read a mounted
// tree.
type Preparer interface {
	Prepare(context.Context, Workload, SaveRequest) (Prepared, error)
}

// Prepared inventories metadata without following links. File digests refer
// to immutable request-scoped content, never to a subsequent live path read.
// Release must resume writers, be idempotent and have a lease expiry fallback.
type Prepared interface {
	Observe(context.Context) (Observation, error)
	Changes(context.Context) ([]Change, error)
	Release(context.Context) error
}

// ChangeSet binds canonical metadata to its verified run. Only Capture builds one.
type ChangeSet struct {
	manifest Manifest
	changes  []Change
}

// Manifest returns the candidate version, not a publication acknowledgment.
func (s ChangeSet) Manifest() Manifest { return s.manifest }

// Entries returns a detached copy of the private metadata.
func (s ChangeSet) Entries() []Change { return slices.Clone(s.changes) }

func (o Observation) check(work Workload, req SaveRequest) error {
	if o.Workload != work || o.BaseDigest != req.BaseDigest || o.Architecture != req.Architecture ||
		o.Revision == "" || len(o.Scope.excluded) == 0 {
		return ErrIncompatible
	}
	if !o.PackagesIdle || !o.CheckpointsIdle {
		return ErrBusy
	}
	return nil
}

// Never pass runtime diagnostics to a save caller.
func failure(ctx context.Context, err error) SaveError {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ErrCanceled
	}
	for _, code := range []SaveError{ErrBusy, ErrCanceled, ErrIncompatible, ErrIntegrity, ErrConflict} {
		if errors.Is(err, code) {
			return code
		}
	}
	return ErrUnavailable
}

// Capture fails closed on an unknown writer state, drift or failed release.
// Preparation and inspection have a bounded runtime lease. Cleanup has
// a separate deadline so cancellation cannot strand the prepared view.
func Capture(ctx context.Context, src Preparer, work Workload, req SaveRequest, parent *Manifest) (set ChangeSet, err error) {
	if err := req.Validate(work.Run, parent); err != nil {
		return ChangeSet{}, err
	}
	if work.PodUID == "" || src == nil {
		return ChangeSet{}, ErrIncompatible
	}
	if ctx.Err() != nil {
		return ChangeSet{}, ErrCanceled
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	view, err := src.Prepare(ctx, work, req)
	if view != nil {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if releaseErr := view.Release(cleanup); releaseErr != nil {
				set, err = ChangeSet{}, ErrUnavailable
			} else if ctx.Err() != nil {
				set, err = ChangeSet{}, ErrCanceled
			}
		}()
	}
	if err != nil || view == nil || ctx.Err() != nil {
		return ChangeSet{}, failure(ctx, err)
	}
	before, err := view.Observe(ctx)
	if err != nil || ctx.Err() != nil {
		return ChangeSet{}, failure(ctx, err)
	}
	if err := before.check(work, req); err != nil {
		return ChangeSet{}, err
	}
	raw, err := view.Changes(ctx)
	if err != nil || ctx.Err() != nil {
		return ChangeSet{}, failure(ctx, err)
	}
	changes, digest, err := inventory(before.Scope, raw)
	if err != nil {
		return ChangeSet{}, err
	}
	after, err := view.Observe(ctx)
	if err != nil || ctx.Err() != nil {
		return ChangeSet{}, failure(ctx, err)
	}
	if err := after.check(work, req); err != nil {
		return ChangeSet{}, err
	}
	if before.Revision != after.Revision || !slices.Equal(before.Scope.excluded, after.Scope.excluded) {
		return ChangeSet{}, ErrBusy
	}
	return ChangeSet{manifest: Manifest{SaveRequest: req, ContentDigest: digest}, changes: changes}, nil
}
