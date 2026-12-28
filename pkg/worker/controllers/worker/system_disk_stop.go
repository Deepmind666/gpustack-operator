package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/utils/json"
	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

const (
	pendingGuard = "gpustack.ai/confirm-unscheduled"
	snapshotPod  = "gpustack.ai/saved-pod"
	snapshotRun  = "gpustack.ai/saved-run"
)

var errSavePending = errors.New("waiting for a restorable system disk snapshot")

// Read the live objects before accepting any previous save or deleting a Pod.
// The stop intent stays in place across transient failures and controller restarts.
func (r *InstanceReconciler) reconcileDiskStop(ctx context.Context, cached *workercore.Instance) (ctrl.Result, error) {
	inst := new(workercore.Instance)
	if err := r.APIReader.Get(ctx, ctrlcli.ObjectKeyFromObject(cached), inst); err != nil {
		return ctrl.Result{}, ctrlcli.IgnoreNotFound(err)
	}
	if inst.UID != cached.UID || !inst.Spec.Stop || inst.DeletionTimestamp != nil {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	launch, err := diskIdentity(inst)
	if err != nil || launch == nil {
		return ctrl.Result{}, errors.New("invalid stop identity")
	}
	done, saveErr := r.stopDiskPod(ctx, inst, launch)
	if ctx.Err() != nil {
		return ctrl.Result{}, ctx.Err()
	}
	message := "Waiting for the saved instance to release compute."
	if saveErr != nil {
		message = "System disk save failed. The instance is retained. Check disk space and storage. Retrying."
		if errors.Is(saveErr, errSavePending) {
			message = errSavePending.Error()
		} else {
			ctrl.LoggerFrom(ctx).Error(saveErr, "system disk stop blocked", "run", launch.Run)
		}
	}
	if done {
		if inst.Status.Phase == InstancePhaseStopped {
			return ctrl.Result{}, nil
		}
		inst.Status = workercore.InstanceStatus{Phase: InstancePhaseStopped}
		return ctrl.Result{}, r.Client.Status().Update(ctx, inst)
	}
	if inst.Status.Phase != InstancePhaseStopping || inst.Status.PhaseMessage != message {
		inst.Status.Phase = InstancePhaseStopping
		inst.Status.PhaseMessage = message
		if err = r.Client.Status().Update(ctx, inst); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
}

func (r *InstanceReconciler) stopDiskPod(ctx context.Context, inst *workercore.Instance, launch *systemdisk.Launch) (bool, error) {
	pod := new(core.Pod)
	err := r.APIReader.Get(ctx, ctrlcli.ObjectKeyFromObject(inst), pod)
	if kerrors.IsNotFound(err) {
		if inst.Annotations[diskStopped] == launch.Run {
			return true, nil
		}
		// A stop can reach the controller before the first Pod has even been rendered.
		if inst.Annotations[diskUnstarted] == launch.Run || inst.Annotations[diskStopped] != "" ||
			(inst.Annotations[diskPin] == "" && launch.Run == launch.Origin) {
			pvc, claimErr := r.diskClaim(ctx, inst, launch)
			if claimErr != nil {
				return false, claimErr
			}
			unused := inst.Annotations[diskUnused]
			if launch.Run == launch.Origin || unused == string(pvc.UID)+":"+launch.Run {
				unused = string(pvc.UID) + ":unused"
			}
			return false, r.recordDiskStop(ctx, inst, launch, unused)
		}
		return false, errors.New("missing Pod without a confirmed stop")
	}
	if err != nil {
		return false, err
	}
	if !meta.IsControlledBy(pod, inst) || pod.UID == "" || pod.ResourceVersion == "" || inst.Annotations[diskPin] == "" {
		return false, errors.New("unverified system disk Pod")
	}
	if pod.DeletionTimestamp != nil && !controllerutil.ContainsFinalizer(pod, pendingGuard) {
		return false, nil
	}
	pvc, err := r.diskClaim(ctx, inst, launch)
	if err != nil {
		return false, err
	}
	launch.ClaimUID = string(pvc.UID)
	if !podMatchesLaunch(pod, launch, pvc.Name) {
		return false, errors.New("system disk Pod changed")
	}
	if pod.Spec.NodeName == "" && len(pod.Status.ContainerStatuses) == 0 && len(pod.Status.InitContainerStatuses) == 0 {
		return false, r.cancelQueuedDisk(ctx, inst, pod, launch)
	}
	// The scheduler can win the race to bind a queued Pod.
	if controllerutil.ContainsFinalizer(pod, pendingGuard) {
		return false, r.releasePendingGuard(ctx, pod)
	}
	preconditions := ctrlcli.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}
	if err = r.saveDisk(ctx, inst, pod, pvc, launch); err != nil {
		return false, err
	}
	if err = r.recordDiskStop(ctx, inst, launch, ""); err != nil {
		return false, err
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	return false, r.Client.Delete(ctx, pod, preconditions)
}

// Hold the unassigned Pod until the unused claim is recorded. If the controller
// restarts between deletion and acknowledgement, the evidence is still present.
func (r *InstanceReconciler) cancelQueuedDisk(ctx context.Context, inst *workercore.Instance, pod *core.Pod, l *systemdisk.Launch) error {
	if pod.DeletionTimestamp == nil {
		if controllerutil.AddFinalizer(pod, pendingGuard) {
			if err := r.Client.Update(ctx, pod); err != nil {
				return err
			}
		}
		return r.Client.Delete(ctx, pod, ctrlcli.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion})
	}
	if inst.Annotations[diskStopped] != l.Run {
		unused := ""
		if l.Origin == l.Run || inst.Annotations[diskUnused] == l.ClaimUID+":"+l.Run {
			unused = l.ClaimUID + ":unused"
		}
		if err := r.recordDiskStop(ctx, inst, l, unused); err != nil {
			return err
		}
	}
	return r.releasePendingGuard(ctx, pod)
}

func (r *InstanceReconciler) releasePendingGuard(ctx context.Context, pod *core.Pod) error {
	if controllerutil.RemoveFinalizer(pod, pendingGuard) {
		return ctrlcli.IgnoreNotFound(r.Client.Update(ctx, pod))
	}
	return nil
}

func (r *InstanceReconciler) recordDiskStop(ctx context.Context, inst *workercore.Instance, launch *systemdisk.Launch, unused string) error {
	delete(inst.Annotations, diskUnstarted)
	inst.Annotations[diskStopped] = launch.Run
	if unused == "" {
		delete(inst.Annotations, diskUnused)
	} else {
		inst.Annotations[diskUnused] = unused
	}
	return r.Client.Update(ctx, inst)
}

func podMatchesLaunch(pod *core.Pod, l *systemdisk.Launch, claim string) bool {
	mounted := false
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.Name == diskVolume && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim {
			mounted = true
		}
	}
	if !mounted {
		return false
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.Name != "main" {
			continue
		}
		for _, e := range c.Env {
			if e.Name == systemdisk.Descriptor {
				var found systemdisk.Launch
				return json.Unmarshal([]byte(e.Value), &found) == nil && found.Disk == l.Disk && found.Run == l.Run
			}
		}
	}
	return false
}

func snapshotResource(kind string) *unstructured.Unstructured {
	obj := new(unstructured.Unstructured)
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: kind})
	return obj
}

func snapshotField(o *unstructured.Unstructured, path ...string) string {
	value, _, _ := unstructured.NestedString(o.Object, path...)
	return value
}

func (r *InstanceReconciler) flushDisk(ctx context.Context, pod *core.Pod, l *systemdisk.Launch) error {
	trusted := false
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if c.Name == syncName && c.Image == os.Getenv(diskSyncImage) {
			for _, env := range c.Env {
				if env.Name == snapshotClass && env.Value == os.Getenv(snapshotClass) {
					trusted = true
				}
			}
		}
	}
	if !trusted || r.diskExec == nil || !validSaveConfig() {
		return errors.New("missing trusted disk helper")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	got, err := r.diskExec(ctx, pod, syncName, []string{"/disk-sync", "flush"})
	if err != nil {
		return fmt.Errorf("flush private disk: %w", err)
	}
	if got != l.Run+":"+l.ClaimUID {
		return errors.New("disk flush result does not match launch")
	}
	return ctx.Err()
}

// A snapshot of a previous run is never replaced by a failed save. Each
// checkpoint belongs to the Instance and is collected only with its owner.
func (r *InstanceReconciler) saveDisk(
	ctx context.Context, inst *workercore.Instance, pod *core.Pod, pvc *core.PersistentVolumeClaim, l *systemdisk.Launch,
) error {
	if pvc.Status.Phase != core.ClaimBound || pvc.Spec.VolumeName == "" {
		return errors.New("system disk is not bound")
	}
	if err := r.flushDisk(ctx, pod, l); err != nil {
		return err
	}
	pv := new(core.PersistentVolume)
	if err := r.APIReader.Get(ctx, ctrlcli.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
		return err
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID || pv.Spec.CSI == nil || pv.Spec.CSI.VolumeHandle == "" ||
		pv.DeletionTimestamp != nil || pv.Status.Phase != core.VolumeBound {
		return errors.New("system volume changed")
	}
	// Reopening uses the original, flushed volume. A site can separately
	// require a recoverable checkpoint by selecting a snapshot class.
	if os.Getenv(snapshotClass) == "" {
		return nil
	}
	snap := snapshotResource("VolumeSnapshot")
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + l.Run}
	class := os.Getenv(snapshotClass)
	err := r.APIReader.Get(ctx, key, snap)
	if kerrors.IsNotFound(err) {
		snap.SetNamespace(key.Namespace)
		snap.SetName(key.Name)
		snap.SetOwnerReferences([]meta.OwnerReference{*meta.NewControllerRef(inst, workercore.SchemeGroupVersionKind("Instance"))})
		snap.SetAnnotations(map[string]string{snapshotRun: l.Run, snapshotPod: string(pod.UID), diskPin: l.ClaimUID, diskOrigin: l.Origin})
		snap.Object["spec"] = map[string]any{"volumeSnapshotClassName": class, "source": map[string]any{"persistentVolumeClaimName": pvc.Name}}
		if err = r.Client.Create(ctx, snap); err != nil {
			return err
		}
		return errSavePending
	}
	if err != nil {
		return err
	}
	a := snap.GetAnnotations()
	if !meta.IsControlledBy(snap, inst) || snap.GetUID() == "" || a[snapshotRun] != l.Run || a[diskOrigin] != l.Origin ||
		a[snapshotPod] != string(pod.UID) ||
		a[diskPin] != l.ClaimUID || snapshotField(snap, "spec", "source", "persistentVolumeClaimName") != pvc.Name ||
		snapshotField(snap, "spec", "volumeSnapshotClassName") != class || snap.GetDeletionTimestamp() != nil {
		return errors.New("unexpected system disk snapshot")
	}
	ready, _, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse")
	_, failed, _ := unstructured.NestedMap(snap.Object, "status", "error")
	created := snap.GetCreationTimestamp()
	if failed || (!ready && !created.IsZero() && time.Since(created.Time) > 5*time.Minute) {
		if !ready {
			uid, version := snap.GetUID(), snap.GetResourceVersion()
			if err = r.Client.Delete(ctx, snap, ctrlcli.Preconditions{UID: &uid, ResourceVersion: &version}); err != nil {
				return err
			}
		}
		return errors.New("snapshot failed or timed out")
	}
	if !ready {
		return errSavePending
	}
	return r.verifySnapshot(ctx, snap, pv)
}

func (r *InstanceReconciler) verifySnapshot(ctx context.Context, snap *unstructured.Unstructured, pv *core.PersistentVolume) error {
	content := snapshotResource("VolumeSnapshotContent")
	name := snapshotField(snap, "status", "boundVolumeSnapshotContentName")
	if name == "" {
		return errors.New("snapshot has no bound content")
	}
	if err := r.APIReader.Get(ctx, ctrlcli.ObjectKey{Name: name}, content); err != nil {
		return err
	}
	ready, _, _ := unstructured.NestedBool(content.Object, "status", "readyToUse")
	if !ready || content.GetDeletionTimestamp() != nil || snapshotField(content, "spec", "deletionPolicy") != "Delete" ||
		snapshotField(content, "spec", "volumeSnapshotRef", "uid") != string(snap.GetUID()) ||
		snapshotField(content, "spec", "source", "volumeHandle") != pv.Spec.CSI.VolumeHandle ||
		snapshotField(content, "spec", "driver") != pv.Spec.CSI.Driver || snapshotField(content, "status", "snapshotHandle") == "" {
		return errors.New("no matching recoverable system disk snapshot")
	}
	return nil
}
