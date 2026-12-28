package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

type diskRejectionClient struct {
	*firstClaimResponse
	fail func() error
}

func (c *diskRejectionClient) Update(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.UpdateOption) error {
	if inst, ok := obj.(*workercore.Instance); ok && c.fail != nil &&
		(inst.Annotations[diskRetryAt] != "" || inst.Annotations[diskRejected] != "") {
		fail := c.fail
		c.fail = nil
		return fail()
	}
	return c.Client.Update(ctx, obj, opts...)
}

func TestSystemDiskRejectionWriteRetry(t *testing.T) {
	busy := kerrors.NewTooManyRequests("busy", 60)
	unavailable := kerrors.NewServiceUnavailable("retry later")
	quota := kerrors.NewForbidden(core.Resource("persistentvolumeclaims"), "disk", errors.New("quota"))
	for _, tc := range []struct {
		name          string
		create, write error
	}{
		{"throttle/busy", busy, busy},
		{"throttle/unavailable", busy, unavailable},
		{"quota/busy", quota, busy},
		{"quota/unavailable", quota, unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			inst, claims := firstClaimFixture(t, tc.create)
			c := &diskRejectionClient{claims, func() error { return tc.write }}
			key := ctrlcli.ObjectKeyFromObject(inst)
			for range 3 {
				_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
				if kerrors.IsForbidden(tc.create) {
					assert.ErrorIs(t, err, errDiskQuota)
				} else {
					assert.NoError(t, err)
				}
			}
			require.Nil(t, c.fail)
			require.NoError(t, c.Get(ctx, key, inst))
			assert.Empty(t, inst.Annotations[diskCreating])
			assert.Empty(t, inst.Annotations[diskAttempt])
			inst.Spec.Stop = true
			require.NoError(t, c.Update(ctx, inst))
			for range 4 {
				_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
				require.NoError(t, err)
			}
			require.NoError(t, c.Get(ctx, key, inst))
			assert.Equal(t, InstancePhaseStopped, inst.Status.Phase)
			require.NoError(t, c.Delete(ctx, inst))
			for range 6 {
				_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
				require.NoError(t, err)
			}
			assert.True(t, kerrors.IsNotFound(c.Get(ctx, key, inst)))
			assert.True(t, kerrors.IsNotFound(c.Get(ctx, key, new(core.Pod))))
			assert.True(t, kerrors.IsNotFound(c.Get(ctx, ctrlcli.ObjectKeyFromObject(c.request), new(core.PersistentVolumeClaim))))
			assert.Equal(t, 1, c.calls)
		})
	}
}

// A different allocation can start while this controller backs off. The
// original rejection is no longer evidence about the live request.
func TestSystemDiskRejectionAfterAllocationChanged(t *testing.T) {
	ctx := t.Context()
	inst, claims := firstClaimFixture(t, kerrors.NewTooManyRequests("busy", 1))
	key := ctrlcli.ObjectKeyFromObject(inst)
	c := &diskRejectionClient{claims, func() error {
		live := new(workercore.Instance)
		require.NoError(t, claims.Get(ctx, key, live))
		require.NotEmpty(t, live.Annotations[diskAttempt])
		live.Annotations[diskAttempt] = "replacement"
		require.NoError(t, claims.Update(ctx, live))
		return kerrors.NewServiceUnavailable("retry later")
	}}
	_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
	require.Error(t, err)
	require.Nil(t, c.fail)
	require.NoError(t, c.Get(ctx, key, inst))
	require.Equal(t, "replacement", inst.Annotations[diskAttempt])
	require.NotEmpty(t, inst.Annotations[diskCreating])
	require.Empty(t, inst.Annotations[diskRetryAt])
	require.Equal(t, 1, c.calls)
}
