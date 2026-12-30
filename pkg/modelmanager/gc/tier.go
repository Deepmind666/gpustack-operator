package gc

import (
	"context"
	"errors"
	"io/fs"

	klog "k8s.io/klog/v2"
)

func (c *Collector) protected(hex string) bool {
	return c.Downloading()[hex] || (c.Pinned != nil && c.Pinned()[hex]) || c.pendingExports()[hex]
}

func (c *Collector) demote(ctx context.Context, cand candidate, high int32) (bool, error) {
	u, err := c.SecondaryUsage()
	if err != nil {
		return false, err
	}
	if !c.Secondary.IsPublished(cand.hex) {
		if cand.size < 0 || !fits(u, cand.size, high) {
			return false, nil
		}
		if err := c.Store.CopyPublishedReplica(ctx, cand.hex, c.Secondary); err != nil && !errors.Is(err, fs.ErrExist) {
			klog.V(2).InfoS("cache demotion copy failed", "digest", cand.hex, "error", err)
			return false, err
		}
	}
	var removed bool
	err = c.Secondary.WithVerifiedReplica(ctx, cand.hex, func() error {
		if _, err := c.SecondaryUsage(); err != nil {
			return err
		}
		rec, err := c.Store.ReadDigest(cand.hex)
		if err != nil {
			return err
		}
		if c.protected(cand.hex) || (!rec.LastUsedTime.IsZero() && c.Now().Sub(rec.LastUsedTime) < c.grace()) {
			return nil
		}
		removed, err = c.Store.RemoveUnreferenced(ctx, cand.hex)
		return err
	})
	if err != nil {
		klog.V(2).InfoS("cache demotion deferred", "digest", cand.hex, "error", err)
	}

	return removed, err
}
