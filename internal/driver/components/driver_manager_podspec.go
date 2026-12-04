package components

import (
	"context"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	rebellionsaiv1alpha1 "github.com/RBLN-SW/rbln-npu-operator/api/v1alpha1"
	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
	"github.com/RBLN-SW/rbln-npu-operator/internal/drivermanager"
	k8sutil "github.com/RBLN-SW/rbln-npu-operator/internal/utils/k8s"
)

const (
	driverShellCommand    = "/bin/sh"
	systemProbeVolumeName = "rbln-system-probe"
)

type mountPathToVolumeSource map[string]corev1.VolumeSource

var subscriptionPathMap = map[string]mountPathToVolumeSource{
	"rhel": {
		"/etc/pki/entitlement": {HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/pki/entitlement", Type: ptr(corev1.HostPathDirectory),
		}},
		"/etc/rhsm": {HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/rhsm", Type: ptr(corev1.HostPathDirectory),
		}},
		"/etc/yum.repos.d": {HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/yum.repos.d", Type: ptr(corev1.HostPathDirectory),
		}},
	},
	"rhcos": {
		"/var/run/secrets/etc-pki-entitlement": {HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/pki/entitlement", Type: ptr(corev1.HostPathDirectory),
		}},
		"/var/run/secrets/rhsm": {HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/rhsm", Type: ptr(corev1.HostPathDirectory),
		}},
		"/etc/yum.repos.d": {HostPath: &corev1.HostPathVolumeSource{
			Path: "/etc/yum.repos.d", Type: ptr(corev1.HostPathDirectory),
		}},
	},
}

// ─── ConfigMap ──────────────────────────────────────────────────────────────

const driverStartupProbeScript = `#!/bin/sh
set -eu

# Cross-component "driver container ready" signal published on the host
# fs so other operands (rbln-validator, etc.) can detect when this
# node's driver has finished installing. Path is a fixed contract;
# consumers stat this exact file.
VALIDATIONS_DIR="` + consts.ValidationsMountPath + `"
COMPONENT_READY_FILE="${VALIDATIONS_DIR}/` + driverCtrReadyFile + `"

# Intra-pod "install pipeline complete" signal written by the driver
# entrypoint after build -> fw update -> module load -> rootfs mount ->
# /dev/rbln* verification finishes. This contract is mandatory; driver
# images that do not implement it cannot pass this probe.
DRIVER_READY_DIR="${` + driverReadyDirEnvName + `:-` + defaultDriverReadyDir + `}"
DRIVER_READY_FILE_NAME="${` + driverReadyFileEnvName + `:-` + defaultDriverReadyFile + `}"
DRIVER_READY_MARKER="${DRIVER_READY_DIR}/${DRIVER_READY_FILE_NAME}"

mkdir -p "${VALIDATIONS_DIR}"

publish_component_ready() {
  TMP_FILE="${COMPONENT_READY_FILE}.tmp"
  : > "${TMP_FILE}"
  mv "${TMP_FILE}" "${COMPONENT_READY_FILE}"
}

# The container root is fresh on restart; the emptyDir install marker is not.
# Do not accept an old install marker before the entrypoint wrapper clears it.
if [ ! -f "` + driverEntrypointStartedFile + `" ]; then
  rm -f "${COMPONENT_READY_FILE}"
  exit 1
fi

# Defense in depth: kernel module is the ground truth for "driver is
# loaded right now"; marker is the ground truth for "the entrypoint
# finished the install pipeline". Either alone has a failure mode
# (module true mid-fw-update; stale marker from a botched cleanup), so
# require both.
if ! /opt/rbln-system-probe/rbln-system-probe; then
  rm -f "${COMPONENT_READY_FILE}"
  echo "Rebellions kernel module not loaded"
  exit 1
fi

if [ ! -f "${DRIVER_READY_MARKER}" ]; then
  rm -f "${COMPONENT_READY_FILE}"
  echo "Driver install marker not present at ${DRIVER_READY_MARKER}"
  exit 1
fi

publish_component_ready
`

func driverStartupProbeData() map[string]string {
	return map[string]string{startupProbeScriptName: driverStartupProbeScript}
}

func (h *driverManagerPatcher) handleConfigMap(ctx context.Context, owner *rebellionsaiv1alpha1.RBLNDriver) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      h.startupProbeConfigMapName(),
			Namespace: h.namespace,
		},
	}
	res, err := controllerutil.CreateOrPatch(ctx, h.client, cm, func() error {
		cm.Data = driverStartupProbeData()
		cm.Immutable = ptr(true)
		return controllerutil.SetOwnerReference(owner, cm, h.scheme)
	})
	if err != nil {
		h.log.Error(err, "Failed to reconcile startup probe ConfigMap")
		return err
	}
	k8sutil.LogReconcileResult(h.log, "Reconciled startup probe ConfigMap", res, "namespace", cm.Namespace, "name", cm.Name)
	return nil
}

// ─── Pod spec builders ──────────────────────────────────────────────────────

func (h *driverManagerPatcher) buildDriverPodSpec(pool nodePool, imagePath string) *corev1.PodSpec {
	additionalVolumeMounts, additionalVolumes := h.buildSubscriptionMountsAndVolumes(pool)

	initContainer := h.buildDriverManagerInitContainer()
	driverContainer := h.buildDriverContainer(additionalVolumeMounts, imagePath, pool.rds)

	volumes := []corev1.Volume{
		{
			Name: hostRunRBLNVolumeName,
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: hostRunRBLNPath, Type: ptr(corev1.HostPathDirectoryOrCreate),
			}},
		},
		{
			Name: consts.ValidationsVolumeName,
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: consts.ValidationsMountPath, Type: ptr(corev1.HostPathDirectoryOrCreate),
			}},
		},
		{
			Name: hostRootVolumeName,
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: hostRootPath, Type: ptr(corev1.HostPathDirectory),
			}},
		},
		{
			Name: hostDevVolumeName,
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: hostDevPath, Type: ptr(corev1.HostPathDirectory),
			}},
		},
		{
			Name: hostSysVolumeName,
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: hostSysPath, Type: ptr(corev1.HostPathDirectory),
			}},
		},
		{
			Name:         chrootTmpVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		{
			Name:         driverReadyVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		{
			Name: h.startupProbeVolumeName(),
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: h.startupProbeConfigMapName()},
				Items:                []corev1.KeyToPath{{Key: startupProbeScriptName, Path: startupProbeScriptName, Mode: ptr(int32(0o755))}},
			}},
		},
	}
	volumes = append(volumes, corev1.Volume{Name: systemProbeVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	driverContainer.VolumeMounts = append(driverContainer.VolumeMounts, corev1.VolumeMount{Name: systemProbeVolumeName, MountPath: "/opt/rbln-system-probe", ReadOnly: true})
	volumes = append(volumes, additionalVolumes...)

	initContainers := []*corev1.Container{initContainer, {
		Name: "install-system-probe", Image: h.systemProbe.Reference, ImagePullPolicy: h.systemProbe.PullPolicy,
		Command:         []string{"/usr/bin/rbln-system-probe", "install"},
		SecurityContext: &corev1.SecurityContext{RunAsUser: ptr(int64(0))},
		VolumeMounts:    []corev1.VolumeMount{{Name: systemProbeVolumeName, MountPath: "/opt/rbln-system-probe"}},
	}}
	probeSecrets := make([]string, 0, len(h.systemProbe.PullSecrets))
	for _, secret := range h.systemProbe.PullSecrets {
		probeSecrets = append(probeSecrets, secret.Name)
	}
	pullSecrets := k8sutil.MergeImagePullSecrets(h.desiredSpec.ImagePullSecrets, h.desiredSpec.Manager.ImagePullSecrets, probeSecrets)
	if pool.rds {
		volumes = append(volumes, h.rdsBindVolumes()...)
		// Appended (not prepended): handleDaemonSet injects DRIVER_CONFIG_DIGEST
		// into InitContainers[0], so the k8s-driver-manager init must stay first.
		initContainers = append(initContainers, h.buildRDSBindConfigSelectInitContainer())
	}

	// Keep the base driver off rds.present nodes: those run the RDS pool's
	// pod instead, so without this a labeled node would schedule two driver
	// pods racing to install the kernel module.
	var affinity *corev1.Affinity
	if h.rdsBindingEnabled && !pool.rds && h.v4DriverVersion() == "" {
		affinity = rdsExclusionAffinity()
	}

	return k8sutil.NewPodSpecBuilder().
		WithServiceAccountName(h.name).
		WithNodeSelector(pool.nodeSelector).
		WithAffinity(affinity).
		WithTolerations(h.desiredSpec.Tolerations).
		WithImagePullSecrets(pullSecrets).
		WithPriorityClassName(h.desiredSpec.PriorityClassName).
		WithVolumes(volumes).
		WithInitContainers(initContainers).
		WithContainers([]*corev1.Container{driverContainer}).
		Build()
}

// rdsExclusionAffinity matches nodes whose rebellions.ai/rds.present label is
// absent or not "true"; NotIn (rather than DoesNotExist) keeps the base driver
// scheduling on nodes explicitly labeled rds.present=false.
func rdsExclusionAffinity() *corev1.Affinity {
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      rdsPresentLabelKey,
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   []string{labelValueTrue},
					}},
				}},
			},
		},
	}
}

func (h *driverManagerPatcher) buildDriverManagerInitContainer() *corev1.Container {
	return k8sutil.NewContainerBuilder().
		WithName(driverManagerInitContainer).
		WithImage(k8sutil.ComposeImageReference(
			h.desiredSpec.Manager.Registry, h.desiredSpec.Manager.Image),
			h.desiredSpec.Manager.Version,
			h.desiredSpec.Manager.ImagePullPolicy,
		).
		WithCommands([]string{driverManagerCommand}).
		WithArgs([]string{driverManagerSyncDriverLabel}).
		WithEnvs(driverManagerInitEnv(h.evictionPolicy)).
		WithSecurityContext(&corev1.SecurityContext{
			Privileged:     ptr(true),
			SELinuxOptions: &corev1.SELinuxOptions{Level: "s0"},
		}).
		WithVolumeMounts([]corev1.VolumeMount{
			{
				// Share the parent so unmounting its driver/ child propagates
				// to the host. A separate child hostPath would hide the host
				// mount behind a container volume mount. The state file stays
				// in this parent, outside the rootfs that gets unmounted.
				Name:             hostRunRBLNVolumeName,
				MountPath:        hostRunRBLNPath,
				MountPropagation: ptr(corev1.MountPropagationBidirectional),
			},
			{
				Name:             hostRootVolumeName,
				MountPath:        "/host",
				ReadOnly:         true,
				MountPropagation: ptr(corev1.MountPropagationHostToContainer),
			},
			{
				Name:      hostDevVolumeName,
				MountPath: "/host/dev",
			},
			{
				Name:      hostSysVolumeName,
				MountPath: hostSysPath,
			},
			{
				Name:      chrootTmpVolumeName,
				MountPath: "/host/tmp",
			},
		}).
		Build()
}

// driverManagerInitEnv keeps the eviction block between NODE_NAME and
// OPERATOR_NAMESPACE, where it has always been: the init container spec feeds
// the template hash, so reordering would re-stamp every driver DaemonSet.
func driverManagerInitEnv(policy drivermanager.NPUPodEvictionPolicy) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "NODE_NAME", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "spec.nodeName"},
		}},
	}
	// Consulted only while driver auto-upgrade is off: with it on,
	// k8s-driver-manager defers the whole cordon-and-evict to the upgrade
	// controller and these have no effect.
	env = append(env, drivermanager.NPUPodEvictionEnv(policy)...)
	return append(env,
		corev1.EnvVar{Name: "OPERATOR_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.namespace"},
		}},
		corev1.EnvVar{Name: "PROC_ROOT", Value: "/host/proc"},
	)
}

// buildDriverContainer takes imagePath as a parameter rather than deriving
// it via GetPrecompiledImagePath itself: Patch already computed this exact
// string to check against the registry, and the checked ref and the
// deployed ref must be the same string by construction, not by two call
// sites happening to agree.
func (h *driverManagerPatcher) buildDriverContainer(
	additionalVolumeMounts []corev1.VolumeMount,
	imagePath string,
	rds bool,
) *corev1.Container {
	pullPolicy := h.resolveImagePullPolicy()

	volumeMounts := []corev1.VolumeMount{
		{
			// The driver container exports its rootfs at this parent's
			// driver/ child. Share the parent so both the export and its
			// removal reach the host. rbln-driver.state is written alongside
			// driver/, keeping its path and lifetime independent of that
			// export. See docs/driver-upgrade.md.
			Name:             hostRunRBLNVolumeName,
			MountPath:        hostRunRBLNDriverMountPath,
			MountPropagation: ptr(corev1.MountPropagationBidirectional),
		},
		{Name: consts.ValidationsVolumeName, MountPath: consts.ValidationsMountPath},
		{Name: hostDevVolumeName, MountPath: hostDevPath},
		{Name: driverReadyVolumeName, MountPath: defaultDriverReadyDir},
		{
			Name:      h.startupProbeVolumeName(),
			MountPath: startupProbeScriptPath,
			SubPath:   startupProbeScriptName,
			ReadOnly:  true,
		},
	}
	volumeMounts = append(volumeMounts, additionalVolumeMounts...)
	if rds {
		volumeMounts = append(volumeMounts, rdsBindConfVolumeMount())
	}

	container := k8sutil.NewContainerBuilder().
		WithName(driverManagerContainer).
		WithCommands([]string{driverShellCommand, "-ec"}).
		WithArgs([]string{
			"rm -f " + driverEntrypointStartedFile + " " + consts.ValidationsMountPath + "/" + driverCtrReadyFile +
				" " + defaultDriverReadyDir + "/" + defaultDriverReadyFile + "\n" +
				": > " + driverEntrypointStartedFile + "\nexec \"$@\"",
			"--", driverInstallerCommand, driverInstallerInitArg,
		}).
		WithEnvs(driverContainerEnvs(h.desiredSpec.Env, rds)).
		WithResources(h.desiredSpec.Resources, "250m", "40Mi").
		WithLifeCycle(&corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{driverShellCommand, "-c", "rm -f " + consts.ValidationsMountPath + "/.driver-ctr-ready"},
				},
			},
		}).
		WithSecurityContext(&corev1.SecurityContext{
			Privileged:     ptr(true),
			RunAsUser:      ptr(int64(0)),
			SELinuxOptions: &corev1.SELinuxOptions{Level: "s0"},
		}).
		WithVolumeMounts(volumeMounts).
		Build()

	container.Image = imagePath
	container.ImagePullPolicy = pullPolicy
	container.StartupProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{
				Command: []string{driverShellCommand, "-c", startupProbeScriptPath},
			},
		},
		TimeoutSeconds:   driverManagerStartupProbeTimeoutSeconds,
		PeriodSeconds:    driverManagerStartupProbePeriodSeconds,
		FailureThreshold: driverManagerStartupProbeFailureThreshold,
	}

	return container
}

func driverContainerEnvs(userEnv []corev1.EnvVar, rdsBinding bool) []corev1.EnvVar {
	envs := append([]corev1.EnvVar{}, userEnv...)
	envs = upsertEnvVar(envs, corev1.EnvVar{Name: driverReadyDirEnvName, Value: defaultDriverReadyDir})
	envs = upsertEnvVar(envs, corev1.EnvVar{Name: driverReadyFileEnvName, Value: defaultDriverReadyFile})
	if rdsBinding {
		envs = upsertEnvVar(envs, corev1.EnvVar{Name: rdsBindingEnvName, Value: rdsBindingEnabledValue})
	}
	return envs
}

func (h *driverManagerPatcher) resolveImagePullPolicy() corev1.PullPolicy {
	policy := h.desiredSpec.ImagePullPolicy
	if policy == "" {
		policy = corev1.PullIfNotPresent
	}
	if h.desiredSpec.Version == "latest" {
		policy = corev1.PullAlways
	}
	return policy
}

func (h *driverManagerPatcher) subscriptionOS(pool nodePool) string {
	if h.openshiftVersion != "" {
		return "rhcos"
	}
	if pool.osRelease == "rhel" {
		return "rhel"
	}
	return ""
}

func (h *driverManagerPatcher) buildSubscriptionMountsAndVolumes(
	pool nodePool,
) ([]corev1.VolumeMount, []corev1.Volume) {
	osType := h.subscriptionOS(pool)
	if osType == "" {
		return nil, nil
	}

	h.log.Info("Mounting subscription entitlements into driver container", "os", osType, "nodePool", pool.name)
	// subscriptionOS only ever yields a key of subscriptionPathMap.
	pathToVolumeSource := subscriptionPathMap[osType]

	mountPaths := make([]string, 0, len(pathToVolumeSource))
	for mountPath := range pathToVolumeSource {
		mountPaths = append(mountPaths, mountPath)
	}
	sort.Strings(mountPaths)

	additionalVolumeMounts := make([]corev1.VolumeMount, 0, len(pathToVolumeSource))
	additionalVolumes := make([]corev1.Volume, 0, len(pathToVolumeSource))
	for i, mountPath := range mountPaths {
		volName := fmt.Sprintf("subscription-config-%d", i)
		additionalVolumeMounts = append(additionalVolumeMounts, corev1.VolumeMount{
			Name: volName, MountPath: mountPath, ReadOnly: true,
		})
		additionalVolumes = append(additionalVolumes, corev1.Volume{
			Name: volName, VolumeSource: pathToVolumeSource[mountPath],
		})
	}

	return additionalVolumeMounts, additionalVolumes
}
