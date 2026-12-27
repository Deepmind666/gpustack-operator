package worker

import (
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/distribution/reference"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

const studentSSHPort int32 = 2222

var (
	// Reserve the repository even when the feature is disabled or a digest was revoked.
	studentRepository = regexp.MustCompile(`(^|/)student/pytorch-dev([:@]|$)`)
	studentImage      = regexp.MustCompile(`^[^/]+/student/pytorch-dev@sha256:[0-9a-f]{64}$`)
	studentNamespace  = regexp.MustCompile(`^gpustack-user-[1-9][0-9]*$`)
)

// ValidateStudentRoot checks the administrator's image and personal namespace policy and
// the restricted student template. Ordinary images use the standard Instance policy.
func ValidateStudentRoot(inst *workercore.Instance) *field.Error {
	spec := &inst.Spec
	if !studentRepository.MatchString(spec.Image) {
		return nil
	}
	_, err := reference.Parse(spec.Image)
	if err != nil || !studentImage.MatchString(spec.Image) ||
		!slices.Contains(strings.Split(os.Getenv("GPUSTACK_STUDENT_ROOT_IMAGE"), ","), spec.Image) {
		return field.Forbidden(field.NewPath("spec.image"), "student image requires an approved registry and SHA-256 digest")
	}
	scope := os.Getenv("GPUSTACK_STUDENT_ROOT_NAMESPACES")
	if !studentNamespace.MatchString(inst.Namespace) ||
		(scope != "all-personal" && !slices.Contains(strings.Split(scope, ","), inst.Namespace)) {
		return field.Forbidden(field.NewPath("metadata.namespace"), "student root is disabled for this namespace")
	}
	switch {
	case spec.Privileged:
		return field.Forbidden(field.NewPath("spec.privileged"), "student root requires an unprivileged container")
	case len(spec.Command) != 0 || len(spec.Env) != 0:
		return field.Forbidden(field.NewPath("spec"), "student root requires the image entrypoint and environment")
	case spec.SSHPublicKey == nil || spec.SSHPublicKey.Name != inst.Name || inst.Name == "":
		return field.Forbidden(field.NewPath("spec.sshPublicKey"), "student root requires the instance's own key")
	case len(spec.Ports) != 1 || spec.Ports[0].Port != 22 || spec.Ports[0].Protocol != core.ProtocolTCP ||
		spec.Ports[0].Name != "SSH":
		return field.Forbidden(field.NewPath("spec.ports"), "student root requires only SSH on TCP port 22")
	case spec.VolumeMount != "/workspace" || spec.Volume.Persistent != nil || spec.Volume.Ephemeral == nil ||
		spec.Volume.Ephemeral.Capacity.Sign() <= 0 || len(spec.AdditionalVolumes) != 0:
		return field.Forbidden(field.NewPath("spec.volume"), "student root requires only a bounded ephemeral /workspace")
	}
	res := spec.Resources
	// The mutating webhook sizes CPU, RAM and local storage only on a running request.
	if !spec.Stop && (res == nil || res.CPU.Sign() <= 0 || res.RAM.Sign() <= 0 || res.LocalStorage.Sign() <= 0) {
		return field.Required(field.NewPath("spec.resources"), "student root requires CPU, RAM and local storage limits")
	}
	if res != nil && (res.AcceleratorPartitionedProfile != "" || res.AcceleratorSlicedMemoryPercentage != 0 ||
		res.AcceleratorSlicedCoresPercentage != 0 || (res.Interface != nil && !res.Interface.IsZero()) ||
		(res.Accelerator != nil && (res.Accelerator.Sign() < 0 || res.Accelerator.CmpInt64(res.Accelerator.Value()) != 0))) {
		return field.Forbidden(field.NewPath("spec.resources"), "student root supports CPU or whole cards without RDMA")
	}
	return nil
}

// configureStudentPod runs the image's own sshd. Admission and reconciliation both check
// the template before rendering, including its single SSH port and same-name key.
func configureStudentPod(pod *core.Pod, hasAccelerator bool) {
	spec := &pod.Spec
	spec.HostUsers = ptr.To(false)
	spec.HostIPC = false
	spec.ShareProcessNamespace = ptr.To(false)
	spec.SecurityContext = &core.PodSecurityContext{
		SeccompProfile: &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault},
	}
	main := &spec.Containers[0]
	main.SecurityContext = &core.SecurityContext{
		RunAsUser:                ptr.To[int64](0),
		RunAsGroup:               ptr.To[int64](0),
		Privileged:               ptr.To(false),
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities: &core.Capabilities{
			Drop: []core.Capability{"ALL"},
			Add: []core.Capability{
				"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL",
				"SETGID", "SETUID", "SETPCAP", "SYS_CHROOT", "AUDIT_WRITE",
			},
		},
	}
	main.Env = []core.EnvVar{{Name: "GPUSTACK_STUDENT_ROOT", Value: "1"}}
	if !hasAccelerator {
		// CUDA base images may default to making every device visible.
		main.Env = append(main.Env, core.EnvVar{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"})
	}
	main.Ports[0].ContainerPort = studentSSHPort
	main.ReadinessProbe = &core.Probe{
		ProbeHandler: core.ProbeHandler{
			TCPSocket: &core.TCPSocketAction{Port: intstr.FromInt32(studentSSHPort)},
		},
		PeriodSeconds: 5,
	}
	// Project only the public keys and keep the directory mount for key rotation.
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == "sshd-authorized-keys" {
			spec.Volumes[i].Secret.Items = []core.KeyToPath{{Key: "authorized_keys", Path: "authorized_keys"}}
		}
	}
	shmLimit := min(main.Resources.Limits.Memory().Value()/2, 4<<30)
	spec.Volumes = append(spec.Volumes, core.Volume{
		Name: "shm",
		VolumeSource: core.VolumeSource{
			EmptyDir: &core.EmptyDirVolumeSource{
				Medium:    core.StorageMediumMemory,
				SizeLimit: resource.NewQuantity(shmLimit, resource.BinarySI),
			},
		},
	})
	main.VolumeMounts = append(main.VolumeMounts,
		core.VolumeMount{Name: "sshd-authorized-keys", MountPath: "/var/run/sshd-authorized-keys", ReadOnly: true},
		core.VolumeMount{Name: "shm", MountPath: "/dev/shm"},
	)
}
