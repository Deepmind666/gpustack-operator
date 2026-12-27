package worker

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	workerctrl "gpustack.ai/gpustack/pkg/worker/controllers/worker"
)

func TestStudentRootAdmission(t *testing.T) {
	ctx := t.Context()
	typ := pinnedType("cpu")
	typ.Spec.UnitResources = workercore.InstanceTypeUnitResources{CPU: "1", RAM: "4Gi"}
	typ.Spec.LocalStorage = "20Gi"
	typ.Status.CPU.Capacity = resource.MustParse("8")
	typ.Status.CPU.OnceMaxRequest = resource.MustParse("8")
	hook := newInstanceWebhook(typ)
	inst := webhookInstance("lab", typ.Name)
	inst.Namespace = "gpustack-user-19"
	inst.Spec.Image = "lab.example/student/pytorch-dev@sha256:" + strings.Repeat("c", 64)
	inst.Spec.Ports = []workercore.InstancePort{{Name: "SSH", Port: 22, Protocol: core.ProtocolTCP}}
	inst.Spec.SSHPublicKey = &core.LocalObjectReference{Name: inst.Name}
	t.Setenv("GPUSTACK_STUDENT_ROOT_IMAGE", inst.Spec.Image)
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
	require.NoError(t, hook.Default(ctx, inst))
	_, err := hook.ValidateCreate(ctx, inst)
	require.NoError(t, err)
	org := inst.DeepCopy()
	org.Namespace = "gpustack-team"
	_, err = hook.ValidateCreate(ctx, org)
	require.True(t, kerrors.IsInvalid(err))

	stopped := inst.DeepCopy()
	stopped.Spec.Stop = true
	stopped.Status.Phase = workerctrl.InstancePhaseStopped
	modified := stopped.DeepCopy()
	modified.Spec.Command = []string{"sh"}
	_, err = hook.ValidateUpdate(ctx, stopped, modified)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.NoError(t, err)

	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "gpustack-user-1")
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.True(t, kerrors.IsInvalid(err))
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
	t.Setenv("GPUSTACK_STUDENT_ROOT_IMAGE", "")
	_, err = hook.ValidateCreate(ctx, inst)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, inst, stopped)
	require.NoError(t, err)
	_, err = hook.ValidateDelete(ctx, stopped)
	require.NoError(t, err)
}
