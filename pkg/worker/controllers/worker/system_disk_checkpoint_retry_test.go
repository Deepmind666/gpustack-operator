package worker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
)

type firstContentFault struct {
	ctrlcli.Reader
	seen map[string]bool
	fail bool
}

func (r *firstContentFault) Get(ctx context.Context, key ctrlcli.ObjectKey, obj ctrlcli.Object, opts ...ctrlcli.GetOption) error {
	if obj.GetObjectKind().GroupVersionKind().Kind == "VolumeSnapshotContent" && r.fail && !r.seen[key.Name] {
		r.seen[key.Name] = true
		return kerrors.NewServiceUnavailable("content not yet readable")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestSystemDiskCheckpointFirstReadFailure(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := testRunningDisk(t, "private")
	launch, err := diskIdentity(inst)
	require.NoError(t, err)
	version := "before"
	flushed := ""
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) {
		flushed = version
		return launch.Run + ":disk-id", nil
	}
	reader := &firstContentFault{Reader: r.APIReader, seen: map[string]bool{}, fail: true}
	r.APIReader = reader
	req := ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(inst)}
	list := func() []unstructured.Unstructured {
		t.Helper()
		snaps := &unstructured.UnstructuredList{}
		snaps.SetGroupVersionKind(snapshotResource("VolumeSnapshotList").GroupVersionKind())
		require.NoError(t, r.Client.List(ctx, snaps, ctrlcli.InNamespace(inst.Namespace)))
		return snaps.Items
	}
	step := func(i int) (int, time.Duration) {
		t.Helper()
		res, e := r.Reconcile(ctx, req)
		require.NoError(t, e)
		snaps := list()
		for j := range snaps {
			if snapshotField(&snaps[j], "status", "boundVolumeSnapshotContentName") == "" {
				readyTestCheckpoint(t, r, &snaps[j], fmt.Sprintf("%s-%d", flushed, i))
			}
		}
		return len(snaps), res.RequeueAfter
	}
	var peak int
	var longest time.Duration
	for i := range 12 {
		n, delay := step(i)
		if delay > 5*time.Second {
			require.NoError(t, r.Client.Get(ctx, req.NamespacedName, inst))
			require.Contains(t, inst.Status.PhaseMessage, "snapshot cleanup")
		}
		peak = max(peak, n)
		longest = max(longest, delay)
		require.NoError(t, r.Client.Get(ctx, req.NamespacedName, pod))
		require.Nil(t, pod.DeletionTimestamp)
	}
	require.LessOrEqual(t, peak, 2, "unconfirmed snapshots in twelve reconciliations")
	require.Greater(t, longest, 5*time.Second)
	require.GreaterOrEqual(t, len(reader.seen), 2)
	// Deliver the first read failure even if the twelfth round just created a candidate.
	snaps := list()
	for i := range snaps {
		if !reader.seen[snapshotField(&snaps[i], "status", "boundVolumeSnapshotContentName")] {
			step(12)
			break
		}
	}
	reader.fail = false
	version = "after"
	for i := range 6 {
		n, _ := step(13 + i)
		require.LessOrEqual(t, n, 2)
	}
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, req.NamespacedName, pod)))
	require.NoError(t, r.Client.Get(ctx, req.NamespacedName, inst))
	require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
	latest := snapshotResource("VolumeSnapshot")
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + inst.Annotations[diskNextSnapshot]}
	require.NoError(t, r.Client.Get(ctx, key, latest))
	require.Contains(t, snapshotField(latest, "status", "boundVolumeSnapshotContentName"), "after-")
}

type checkpointDeleteCheck struct {
	ctrlcli.Client
	t        *testing.T
	attempts int
}

func (c *checkpointDeleteCheck) Delete(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.DeleteOption) error {
	c.attempts++
	p := new(ctrlcli.DeleteOptions).ApplyOptions(opts).Preconditions
	require.NotNil(c.t, p)
	require.NotNil(c.t, p.UID)
	require.NotNil(c.t, p.ResourceVersion)
	require.Equal(c.t, obj.GetUID(), *p.UID)
	require.Equal(c.t, obj.GetResourceVersion(), *p.ResourceVersion)
	return kerrors.NewConflict(core.Resource("volumesnapshots"), obj.GetName(), fmt.Errorf("snapshot changed"))
}

func TestSystemDiskRetiresOnlySupersededCheckpoint(t *testing.T) {
	for _, tc := range []string{"changed uid", "changed owner", "changed run", "delete conflict", "CSI finalizer", "confirmed"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			inst, r, pod := testRunningDisk(t, "private")
			launch, err := diskIdentity(inst)
			require.NoError(t, err)
			r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) {
				return launch.Run + ":disk-id", nil
			}
			key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + launch.Run}
			_, err = r.stopDiskPod(ctx, inst, launch)
			require.ErrorIs(t, err, errSavePending)
			old := snapshotResource("VolumeSnapshot")
			require.NoError(t, r.Client.Get(ctx, key, old))
			readyTestCheckpoint(t, r, old, "first")
			if tc == "confirmed" {
				r.Client = diskDeleteConflict{r.Client}
				_, err = r.stopDiskPod(ctx, inst, launch)
				require.True(t, kerrors.IsConflict(err))
				require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(inst), inst))
			}
			// Losing the pending handle requires a new checkpoint.
			r = &InstanceReconciler{Client: r.Client, APIReader: r.APIReader, diskExec: r.diskExec}
			_, err = r.stopDiskPod(ctx, inst, launch)
			require.ErrorIs(t, err, errSavePending)
			readyNextCheckpoint(t, r, key)
			switch tc {
			case "changed uid":
				inst.Annotations[diskPriorSnapshot] = old.GetName() + "/obsolete"
				require.NoError(t, r.Client.Update(ctx, inst))
			case "changed owner":
				old.SetOwnerReferences(nil)
				require.NoError(t, r.Client.Update(ctx, old))
			case "changed run":
				a := old.GetAnnotations()
				a[snapshotRun] = "another"
				old.SetAnnotations(a)
				require.NoError(t, r.Client.Update(ctx, old))
			case "CSI finalizer":
				old.SetFinalizers([]string{"example.org/cleanup"})
				require.NoError(t, r.Client.Update(ctx, old))
			}
			// Reconstruct the reconciler after reservation, including the
			// outstanding deletion. The cap must not depend on process memory.
			check := &checkpointDeleteCheck{Client: r.Client, t: t}
			if tc != "CSI finalizer" {
				r.Client = check
			}
			r = &InstanceReconciler{Client: r.Client, APIReader: r.APIReader, diskExec: r.diskExec}
			before := inst.Annotations[diskNextSnapshot]
			_, err = r.stopDiskPod(ctx, inst, launch)
			if tc == "confirmed" {
				require.ErrorIs(t, err, errSavePending)
				require.NotEqual(t, before, inst.Annotations[diskNextSnapshot])
			} else {
				require.ErrorIs(t, err, errSnapshotLimit)
				require.Equal(t, before, inst.Annotations[diskNextSnapshot])
			}
			require.NoError(t, r.Client.Get(ctx, key, old))
			require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
			if tc == "delete conflict" {
				require.Equal(t, 1, check.attempts)
			} else {
				require.Zero(t, check.attempts)
			}
			if tc == "CSI finalizer" {
				require.NotNil(t, old.GetDeletionTimestamp())
				_, err = r.stopDiskPod(ctx, inst, launch)
				require.ErrorIs(t, err, errSnapshotLimit)
				require.Equal(t, before, inst.Annotations[diskNextSnapshot])
			}
		})
	}
}
