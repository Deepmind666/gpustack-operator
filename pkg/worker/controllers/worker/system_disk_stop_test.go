package worker

import (
	"context"
	"encoding/json"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

func diskSelector(key string) *core.NodeSelector {
	return &core.NodeSelector{NodeSelectorTerms: []core.NodeSelectorTerm{{MatchExpressions: []core.NodeSelectorRequirement{
		{Key: key, Operator: core.NodeSelectorOpIn, Values: []string{"west"}},
	}}}}
}

func bindTestDisk(t *testing.T, r *InstanceReconciler, inst *workercore.Instance) {
	t.Helper()
	ctx := t.Context()
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	claim, err := r.diskClaim(ctx, inst, l)
	require.NoError(t, err)
	claim.Spec.VolumeName = "pv1"
	require.NoError(t, r.Client.Update(ctx, claim))
	claim.Status.Phase = core.ClaimBound
	require.NoError(t, r.Client.Status().Update(ctx, claim))
	pv := &core.PersistentVolume{ObjectMeta: meta.ObjectMeta{Name: "pv1"}, Spec: core.PersistentVolumeSpec{
		ClaimRef:               &core.ObjectReference{UID: claim.UID, Namespace: claim.Namespace, Name: claim.Name},
		PersistentVolumeSource: core.PersistentVolumeSource{CSI: &core.CSIPersistentVolumeSource{Driver: "test.csi", VolumeHandle: "original"}},
		NodeAffinity:           &core.VolumeNodeAffinity{Required: diskSelector("zone")},
	}}
	require.NoError(t, r.Client.Create(ctx, pv))
	pv.Status.Phase = core.VolumeBound
	require.NoError(t, r.Client.Status().Update(ctx, pv))
}

func TestSystemDiskPlacement(t *testing.T) {
	inst, r, pod := diskFixture(t)
	bindTestDisk(t, r, inst)
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	injectModelArtifactAffinity(pod, diskSelector("workspace"))
	require.NoError(t, r.attachSystemDisk(t.Context(), inst, pod, false))
	terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	require.Len(t, terms, 1)
	require.Len(t, terms[0].MatchExpressions, 2)
	require.Equal(t, "workspace", terms[0].MatchExpressions[0].Key)
	require.Equal(t, "zone", terms[0].MatchExpressions[1].Key)
}

func TestSystemDiskCancelledBeforeScheduling(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := diskFixture(t)
	next := pod.DeepCopy()
	require.NoError(t, r.attachSystemDisk(ctx, inst, pod, false))
	require.NoError(t, r.Client.Create(ctx, pod))
	inst.Spec.Stop = true
	require.NoError(t, r.Client.Update(ctx, inst))
	for range 3 {
		_, err := r.reconcileDiskStop(ctx, inst)
		require.NoError(t, err)
		require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(inst), inst))
	}
	require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
	require.Equal(t, "disk-id:unused", inst.Annotations[diskUnused])
	inst.Spec.Stop = false
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	require.NoError(t, r.Client.Update(ctx, inst))
	require.NoError(t, r.attachSystemDisk(ctx, inst, next, false))
	env := next.Spec.Containers[0].Env
	var l systemdisk.Launch
	require.NoError(t, json.Unmarshal([]byte(env[len(env)-1].Value), &l))
	require.True(t, l.Unused)
	require.NotEqual(t, l.Run, l.Origin)
	_, err := systemdisk.Prepare(t.TempDir(), l)
	require.NoError(t, err)
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: SystemDiskClaimPrefix + l.Environment}
	require.NoError(t, r.Client.Delete(ctx, &core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}))
	_, err = r.diskClaim(ctx, inst, &l)
	require.Error(t, err)
}

func testRunningDisk(t *testing.T, class string) (*workercore.Instance, *InstanceReconciler, *core.Pod) {
	t.Helper()
	ctx := t.Context()
	inst, r, pod := diskFixture(t)
	t.Setenv(snapshotClass, class)
	bindTestDisk(t, r, inst)
	require.NoError(t, r.attachSystemDisk(ctx, inst, pod, false))
	require.NoError(t, r.Client.Create(ctx, pod))
	require.NoError(t, r.allowDiskScheduling(ctx, inst, pod))
	pod.Spec.NodeName = "node1"
	require.NoError(t, r.Client.Update(ctx, pod))
	inst.Spec.Stop = true
	require.NoError(t, r.Client.Update(ctx, inst))
	return inst, r, pod
}

func TestSystemDiskFailedSaveKeepsPodAndCheckpoint(t *testing.T) {
	ctx := t.Context()
	for name, failure := range map[string]error{"full": syscall.ENOSPC, "storage": syscall.EIO, "interrupted": context.Canceled, "wrong-run": nil} {
		t.Run(name, func(t *testing.T) {
			inst, r, pod := testRunningDisk(t, "private")
			old := snapshotResource("VolumeSnapshot")
			old.SetNamespace(inst.Namespace)
			old.SetName("gs-save-previous")
			old.Object["status"] = map[string]any{"readyToUse": true}
			require.NoError(t, r.Client.Create(ctx, old))
			called := false
			r.diskExec = func(_ context.Context, _ *core.Pod, container string, argv []string) (string, error) {
				called = true
				require.Equal(t, syncName, container)
				require.Equal(t, []string{"/disk-sync", "flush"}, argv)
				return "previous:disk-id", failure
			}
			res, err := r.reconcileDiskStop(ctx, inst)
			require.NoError(t, err)
			require.True(t, called)
			require.Positive(t, res.RequeueAfter)
			require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(inst), inst))
			require.Equal(t, InstancePhaseStopping, inst.Status.Phase)
			require.Contains(t, inst.Status.PhaseMessage, "save failed")
			require.Empty(t, inst.Annotations[diskStopped])
			require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
			require.Nil(t, pod.DeletionTimestamp)
			require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(old), old))
			require.Equal(t, map[string]any{"readyToUse": true}, old.Object["status"])
		})
	}
}

func TestSystemDiskStopWaitsForVerifiedSnapshot(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := testRunningDisk(t, "private")
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) { return l.Run + ":disk-id", nil }
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorIs(t, err, errSavePending)
	snap := snapshotResource("VolumeSnapshot")
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + l.Run}
	require.NoError(t, r.Client.Get(ctx, key, snap))
	snap.Object["status"] = map[string]any{"error": map[string]any{"message": "storage unavailable"}}
	require.NoError(t, r.Client.Update(ctx, snap))
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorContains(t, err, "snapshot failed")
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorIs(t, err, errSavePending)
	require.NoError(t, r.Client.Get(ctx, key, snap))
	snap.Object["status"] = map[string]any{"readyToUse": true, "boundVolumeSnapshotContentName": "content"}
	require.NoError(t, r.Client.Update(ctx, snap))
	content := snapshotResource("VolumeSnapshotContent")
	content.SetName("content")
	source := map[string]any{"volumeHandle": "other-volume"}
	content.Object["spec"] = map[string]any{
		"driver": "test.csi", "deletionPolicy": "Delete", "source": source,
		"volumeSnapshotRef": map[string]any{"uid": string(snap.GetUID())},
	}
	content.Object["status"] = map[string]any{"readyToUse": true, "snapshotHandle": "checkpoint"}
	require.NoError(t, r.Client.Create(ctx, content))
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorContains(t, err, "no matching")
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	content.Object["spec"].(map[string]any)["source"] = map[string]any{"volumeHandle": "original"}
	require.NoError(t, r.Client.Update(ctx, content))
	done, err := r.stopDiskPod(ctx, inst, l)
	require.NoError(t, err)
	require.False(t, done)
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod)))
	done, err = r.stopDiskPod(ctx, inst, l)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, l.Run, inst.Annotations[diskStopped])
	require.Empty(t, inst.Annotations[diskUnused])
	require.NoError(t, r.Client.Get(ctx, key, snap))
}

func TestSystemDiskStopInterruptedBeforeCreate(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := diskFixture(t)
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	_, err = r.diskClaim(ctx, inst, l)
	require.NoError(t, err)
	// Stop after persisting the first pin but before rendering a Pod.
	_, err = r.stopDiskPod(ctx, inst, l)
	require.NoError(t, err)
	require.Equal(t, "disk-id:unused", inst.Annotations[diskUnused])
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	require.NoError(t, r.Client.Update(ctx, inst))
	require.NoError(t, r.attachSystemDisk(ctx, inst, pod, false))
	require.Contains(t, pod.Spec.SchedulingGates, core.PodSchedulingGate{Name: diskUnstarted})
	l, err = diskIdentity(inst)
	require.NoError(t, err)
	// Failed Pod creation on retry also preserves the original grant.
	_, err = r.stopDiskPod(ctx, inst, l)
	require.NoError(t, err)
	require.Equal(t, "disk-id:unused", inst.Annotations[diskUnused])
	require.Equal(t, l.Run, inst.Annotations[diskStopped])
}

func TestSystemDiskUnknownWriterCannotBeReinitialized(t *testing.T) {
	inst, r, pod := testRunningDisk(t, "private")
	require.Empty(t, inst.Annotations[diskUnstarted])
	require.NotContains(t, pod.Spec.SchedulingGates, core.PodSchedulingGate{Name: diskUnstarted})
	require.NoError(t, r.Client.Delete(t.Context(), pod))
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	_, err = r.stopDiskPod(t.Context(), inst, l)
	require.ErrorContains(t, err, "missing Pod")
	require.Empty(t, inst.Annotations[diskUnused])
}

func TestSystemDiskFlushOnly(t *testing.T) {
	inst, r, pod := testRunningDisk(t, "")
	ctx := t.Context()
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) { return "", syscall.EIO }
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorIs(t, err, syscall.EIO)
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) { return l.Run + ":disk-id", nil }
	_, err = r.stopDiskPod(ctx, inst, l)
	require.NoError(t, err)
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod)))
	_, err = r.diskClaim(ctx, inst, l)
	require.NoError(t, err)
}

func TestSystemDiskCannotDowngradeCheckpoint(t *testing.T) {
	inst, r, pod := testRunningDisk(t, "private")
	t.Setenv(snapshotClass, "")
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) { return l.Run + ":disk-id", nil }
	_, err = r.stopDiskPod(t.Context(), inst, l)
	require.Error(t, err)
	require.NoError(t, r.Client.Get(t.Context(), ctrlcli.ObjectKeyFromObject(pod), pod))
}
