package components

import (
	"context"
	"fmt"
	"strings"

	utilversion "k8s.io/apimachinery/pkg/util/version"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	resourcev1 "k8s.io/api/resource/v1"
	kapierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	rblnv1beta1 "github.com/RBLN-SW/rbln-npu-operator/api/v1beta1"
	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
	"github.com/RBLN-SW/rbln-npu-operator/internal/draclass"
	k8sutil "github.com/RBLN-SW/rbln-npu-operator/internal/utils/k8s"
)

const (
	draCDIRootPath       = "/var/run/cdi"
	draHostRunRBLNPath   = "/run/rbln"
	draHostUsrBinPath    = "/usr/bin"
	draHostUsrBinMount   = "/host/usr/bin"
	draClusterRoleSuffix = "-role"
	draClusterBindSuffix = "-rolebinding"
	draExtendedResource  = "rebellions.ai/npu"
	// KEP-5304 metadata directory consumed by KubeVirt's virt-launcher.
	draKubeVirtMetadataPath = "/var/run/kubernetes.io/dra-device-attributes"
	// Named for the rbln-k8s-dra-driver repo, not this component.
	draLogLevelEnv  = "RBLN_DRA_DRIVER_LOG_LEVEL"
	draLogFormatEnv = "RBLN_DRA_DRIVER_LOG_FORMAT"
)

type draKubeletPluginPatcher struct {
	basePatcher
	desiredSpec *rblnv1beta1.RBLNDRAKubeletPluginSpec
	podDefaults *rblnv1beta1.PodDefaultsSpec
}

func NewDRAKubeletPluginPatcher(client client.Client, log logr.Logger, namespace string, cpSpec *rblnv1beta1.RBLNClusterPolicySpec, scheme *runtime.Scheme, openshiftVersion string) Patcher {
	synced := syncSpec(cpSpec, cpSpec.DRAKubeletPlugin)
	return &draKubeletPluginPatcher{
		basePatcher: basePatcher{
			client:           client,
			log:              log,
			scheme:           scheme,
			name:             consts.RBLNBaseName + "-" + consts.RBLNDRAKubeletPluginName,
			namespace:        namespace,
			openshiftVersion: openshiftVersion,
			enabled:          synced.IsEnabled(),
			workloadType:     consts.RBLNWorkloadConfigAll,
		},
		desiredSpec: &synced,
		podDefaults: cpSpec.PodDefaults,
	}
}

func (h *draKubeletPluginPatcher) Patch(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy) error {
	if !h.IsEnabled() {
		return nil
	}
	if err := h.reconcileServiceAccount(ctx, owner); err != nil {
		return err
	}
	if err := h.reconcileOpenShiftRBAC(ctx, owner); err != nil {
		return err
	}
	if err := h.handleClusterRole(ctx, owner); err != nil {
		return err
	}
	if err := h.handleClusterRoleBinding(ctx, owner); err != nil {
		return err
	}
	if err := h.reconcileNodeViewerClusterRBAC(ctx, owner); err != nil {
		return err
	}
	if err := h.handleDRAClass(ctx, owner); err != nil {
		return err
	}
	return h.handleDaemonSet(ctx, owner)
}

func (h *draKubeletPluginPatcher) CleanUp(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy) error {
	h.log.V(consts.VDebug).Info("Cleaning up disabled component", "component", "DRA kubelet plugin")
	if err := h.deleteDaemonSet(ctx); err != nil {
		return err
	}
	if err := h.deleteDeviceClass(ctx); err != nil {
		return err
	}
	if err := h.deleteIfExists(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: h.clusterRoleBindingName()},
	}); err != nil {
		return err
	}
	if err := h.deleteIfExists(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: h.clusterRoleName()},
	}); err != nil {
		return err
	}
	if err := h.deleteNodeViewerClusterRBAC(ctx); err != nil {
		return err
	}
	if err := h.deleteOpenShiftRBAC(ctx); err != nil {
		return err
	}
	return h.deleteServiceAccount(ctx)
}

func (h *draKubeletPluginPatcher) clusterRoleName() string {
	return h.name + draClusterRoleSuffix
}

func (h *draKubeletPluginPatcher) clusterRoleBindingName() string {
	return h.name + draClusterBindSuffix
}

func (h *draKubeletPluginPatcher) handleDRAClass(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy) error {
	npuCEL := fmt.Sprintf("device.driver == %q && device.attributes[%q].type == %q",
		consts.DRADriverName, consts.DRADriverName, "npu")
	if err := h.handleDeviceClass(ctx, owner, consts.DRADeviceClass, npuCEL, ptr(draExtendedResource)); err != nil {
		return err
	}
	for _, count := range []int{1, 4} {
		selector := fmt.Sprintf("device.driver == %q && device.attributes[%q].type == %q && has(device.attributes[%q].partitionMode) && device.attributes[%q].partitionMode == %q",
			consts.DRADriverName, consts.DRADriverName, "npu-vf", consts.DRADriverName, consts.DRADriverName, fmt.Sprintf("vf%d", count))
		if err := h.handleDeviceClass(ctx, owner, draclass.VFName(consts.DRADeviceClass, count), selector, ptr(fmt.Sprintf("rebellions.ai/npu-vf%d", count))); err != nil {
			return err
		}
	}
	// No extended-resource bridge on purpose — passthrough devices must be
	// requested explicitly through a ResourceClaim.
	// Keep whole-device requests separate from VFs, as in the standalone DRA chart.
	vfioCEL := fmt.Sprintf("device.driver == %q && device.attributes[%q].type == %q && has(device.attributes[%q].vf) && !device.attributes[%q].vf",
		consts.DRADriverName, consts.DRADriverName, "vfio", consts.DRADriverName, consts.DRADriverName)
	if err := h.handleDeviceClass(ctx, owner, consts.DRAVFIODeviceClass, vfioCEL, nil); err != nil {
		return err
	}
	for _, count := range []int{1, 4} {
		selector := fmt.Sprintf("device.driver == %q && device.attributes[%q].type == %q && has(device.attributes[%q].vf) && device.attributes[%q].vf && has(device.attributes[%q].partitionMode) && device.attributes[%q].partitionMode == %q",
			consts.DRADriverName, consts.DRADriverName, "vfio", consts.DRADriverName, consts.DRADriverName, consts.DRADriverName, consts.DRADriverName, fmt.Sprintf("vf%d", count))
		if err := h.handleDeviceClass(ctx, owner, draclass.VFIOName(draclass.VFName(consts.DRADeviceClass, count)), selector, nil); err != nil {
			return err
		}
	}
	return nil
}

func (h *draKubeletPluginPatcher) handleDeviceClass(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy, name, celExpression string, extendedResourceName *string) error {
	deviceClass := &resourcev1.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}

	res, err := controllerutil.CreateOrPatch(ctx, h.client, deviceClass, func() error {
		deviceClass.Spec = resourcev1.DeviceClassSpec{
			Selectors: []resourcev1.DeviceSelector{
				{
					CEL: &resourcev1.CELDeviceSelector{
						Expression: celExpression,
					},
				},
			},
			ExtendedResourceName: extendedResourceName,
		}
		return ctrl.SetControllerReference(owner, deviceClass, h.scheme)
	})
	if err != nil {
		return err
	}
	k8sutil.LogReconcileResult(h.log, "Reconciled DRA DeviceClass", res, "name", deviceClass.Name)
	return nil
}

func (h *draKubeletPluginPatcher) deleteDeviceClass(ctx context.Context) error {
	for _, name := range draclass.Names(consts.DRADeviceClass) {
		if err := h.client.Delete(ctx, &resourcev1.DeviceClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
		}); err != nil && !kapierrors.IsNotFound(err) && !isNoMatchError(err) {
			return err
		}
	}
	return nil
}

func isNoMatchError(err error) bool {
	if err == nil {
		return false
	}
	return apimeta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) || strings.Contains(err.Error(), "no matches for kind")
}

func (h *draKubeletPluginPatcher) handleClusterRole(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy) error {
	clusterRole := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: h.clusterRoleName()}}

	res, err := controllerutil.CreateOrPatch(ctx, h.client, clusterRole, func() error {
		clusterRole.Rules = []rbacv1.PolicyRule{
			{APIGroups: []string{"rebellions.ai"}, Resources: []string{"rblnclusterpolicies"}, ResourceNames: []string{owner.Name}, Verbs: []string{"get"}},
			{
				APIGroups: []string{"resource.k8s.io"},
				Resources: []string{"resourceclaims"},
				Verbs:     []string{"get"},
			},
			{
				APIGroups: []string{"resource.k8s.io"},
				Resources: []string{"deviceclasses", "resourceclasses"},
				Verbs:     []string{"get", "list", "watch"},
			},
			{
				APIGroups: []string{""},
				Resources: []string{"nodes"},
				Verbs:     []string{"get"},
			},
			{
				APIGroups: []string{"resource.k8s.io"},
				Resources: []string{"resourceslices"},
				Verbs:     []string{"get", "list", "watch", "create", "update", "patch", "delete"},
			},
		}
		return ctrl.SetControllerReference(owner, clusterRole, h.scheme)
	})
	if err != nil {
		h.log.Error(err, "Failed to reconcile DRA kubelet plugin ClusterRole")
		return err
	}
	k8sutil.LogReconcileResult(h.log, "Reconciled DRA kubelet plugin ClusterRole", res, "name", clusterRole.Name)
	return nil
}

func (h *draKubeletPluginPatcher) handleClusterRoleBinding(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy) error {
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: h.clusterRoleBindingName()}}

	res, err := controllerutil.CreateOrPatch(ctx, h.client, binding, func() error {
		binding.RoleRef = rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     h.clusterRoleName(),
		}
		binding.Subjects = []rbacv1.Subject{
			{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      h.name,
				Namespace: h.namespace,
			},
		}
		return ctrl.SetControllerReference(owner, binding, h.scheme)
	})
	if err != nil {
		h.log.Error(err, "Failed to reconcile DRA kubelet plugin ClusterRoleBinding")
		return err
	}
	k8sutil.LogReconcileResult(h.log, "Reconciled DRA kubelet plugin ClusterRoleBinding", res, "name", binding.Name)
	return nil
}

func (h *draKubeletPluginPatcher) buildDRAContainer() *corev1.Container {
	env := []corev1.EnvVar{
		{Name: "CDI_ROOT", Value: draCDIRootPath},
		{Name: "KUBELET_REGISTRAR_DIRECTORY_PATH", Value: h.desiredSpec.KubeletRegistrarDirectoryPath},
		{Name: "KUBELET_PLUGINS_DIRECTORY_PATH", Value: h.desiredSpec.KubeletPluginsDirectoryPath},
		{
			Name: "NODE_NAME",
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{
				APIVersion: "v1", FieldPath: "spec.nodeName",
			}},
		},
		{
			Name: "NAMESPACE",
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{
				APIVersion: "v1", FieldPath: "metadata.namespace",
			}},
		},
	}
	env = mergeEnvVars(env, loggingEnvVars(h.desiredSpec.Logging, draLogLevelEnv, draLogFormatEnv))

	var livenessProbe *corev1.Probe
	if h.desiredSpec.HealthcheckPort > 0 {
		env = append(env, corev1.EnvVar{
			Name:  "HEALTHCHECK_PORT",
			Value: fmt.Sprintf("%d", h.desiredSpec.HealthcheckPort),
		})
		livenessProbe = &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				GRPC: &corev1.GRPCAction{
					Port:    h.desiredSpec.HealthcheckPort,
					Service: ptr("liveness"),
				},
			},
			FailureThreshold: 3,
			PeriodSeconds:    10,
		}
	}

	return k8sutil.NewContainerBuilder().
		WithName(h.name).
		WithImage(k8sutil.ComposeImageReference(h.desiredSpec.Registry, h.desiredSpec.Image), h.desiredSpec.Version, h.desiredSpec.ImagePullPolicy).
		WithCommands([]string{"npu-kubelet-plugin"}).
		WithResources(h.desiredSpec.Resources, "250m", "40Mi").
		WithSecurityContext(&corev1.SecurityContext{Privileged: ptr(true)}).
		WithEnvs(env).
		WithLivenessProbe(livenessProbe).
		WithVolumeMounts([]corev1.VolumeMount{
			{Name: consts.ValidationsVolumeName, MountPath: consts.ValidationsMountPath},
			{Name: "plugins-registry", MountPath: h.desiredSpec.KubeletRegistrarDirectoryPath},
			{Name: "plugins", MountPath: h.desiredSpec.KubeletPluginsDirectoryPath},
			{Name: "cdi", MountPath: draCDIRootPath},
			{Name: "host-dev", MountPath: "/dev"},
			{Name: "host-run-rbln", MountPath: draHostRunRBLNPath},
			{Name: "host-usr-bin", MountPath: draHostUsrBinMount, ReadOnly: true},
			// No /sys hostPath mount: the container is privileged, so the
			// runtime-provided sysfs already exposes the host PCI tree the
			// vfio device scan reads.
			{Name: "kubevirt-dra-metadata", MountPath: draKubeVirtMetadataPath},
		}).
		Build()
}

// Released images without managed inventory support retain their original gate.
func legacyDRAStartup(tag string) bool {
	tag, _, _ = strings.Cut(tag, "@")
	v, err := utilversion.ParseSemantic(tag)
	if err != nil || v.Major() != 0 {
		return false
	}
	if v.Minor() < 3 {
		return true
	}
	return v.Minor() == 3 && v.Patch() == 0 && (v.PreRelease() == "rc1" || v.PreRelease() == "rc2" || v.PreRelease() == "rc3")
}

// buildPodSpec gates the plugin on partition-aware container readiness or
// VFIO binding for vm-passthrough nodes.
func (h *draKubeletPluginPatcher) buildPodSpec(owner *rblnv1beta1.RBLNClusterPolicy) *corev1.PodSpec {
	initContainer := buildDRAReadyInitContainer(owner.Spec.Validator)
	initContainer.Env = append(initContainer.Env, corev1.EnvVar{
		Name: "CLUSTER_POLICY_NAME", Value: owner.Name,
	})
	draContainer := h.buildDRAContainer()
	if !legacyDRAStartup(h.desiredSpec.Version) {
		initContainer = buildGateInitContainer(consts.DriverInstallationGate, owner.Spec.Validator)
	}

	return k8sutil.NewPodSpecBuilder().
		WithServiceAccountName(h.name).
		WithNodeSelector(map[string]string{"rebellions.ai/npu.deploy.dra-kubelet-plugin": "true"}).
		WithAffinity(h.desiredSpec.Affinity).
		WithTolerations(h.desiredSpec.Tolerations).
		WithImagePullSecrets(operandPullSecrets(h.desiredSpec.ImagePullSecrets, owner.Spec.Validator.ImagePullSecrets)).
		WithPriorityClassName(podDefaultsPriorityClassName(h.podDefaults)).
		WithVolumes([]corev1.Volume{
			hostPathVolume(consts.ValidationsVolumeName, consts.ValidationsMountPath, corev1.HostPathDirectoryOrCreate),
			{
				Name: "plugins-registry",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
					Path: h.desiredSpec.KubeletRegistrarDirectoryPath, Type: ptr(corev1.HostPathDirectoryOrCreate),
				}},
			},
			{
				Name: "plugins",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
					Path: h.desiredSpec.KubeletPluginsDirectoryPath, Type: ptr(corev1.HostPathDirectoryOrCreate),
				}},
			},
			hostPathVolume("cdi", draCDIRootPath, corev1.HostPathDirectoryOrCreate),
			hostPathVolume("host-dev", "/dev", corev1.HostPathDirectory),
			hostPathVolume("host-run-rbln", draHostRunRBLNPath, corev1.HostPathDirectoryOrCreate),
			hostPathVolume("host-usr-bin", draHostUsrBinPath, corev1.HostPathDirectory),
			hostPathVolume("kubevirt-dra-metadata", draKubeVirtMetadataPath, corev1.HostPathDirectoryOrCreate),
			// Mounted by the component-gate init container only; the plugin container
			// relies on the runtime-provided sysfs (see buildDRAContainer).
			hostPathVolume("host-sys", "/sys", corev1.HostPathDirectory),
		}).
		WithInitContainers([]*corev1.Container{initContainer}).
		WithContainers([]*corev1.Container{draContainer}).
		Build()
}

func (h *draKubeletPluginPatcher) handleDaemonSet(ctx context.Context, owner *rblnv1beta1.RBLNClusterPolicy) error {
	podSpec := h.buildPodSpec(owner)

	builder := k8sutil.NewDaemonSetBuilder(h.name, h.namespace)
	ds := builder.Build()

	sel := selectorLabels(consts.RBLNDRAKubeletPluginName)

	res, err := controllerutil.CreateOrPatch(ctx, h.client, ds, func() error {
		builder.
			WithLabelSelectors(sel).
			WithLabels(h.desiredSpec.Labels).
			WithAnnotations(h.desiredSpec.Annotations).
			WithPodSpec(podSpec)
		applyUpdateStrategy(ds, h.desiredSpec.UpdateStrategy)
		return ctrl.SetControllerReference(owner, ds, h.scheme)
	})
	if err != nil {
		h.log.Error(err, "Failed to reconcile DRA kubelet plugin DaemonSet")
		return err
	}
	k8sutil.LogReconcileResult(h.log, "Reconciled DRA kubelet plugin DaemonSet", res, "namespace", ds.Namespace, "name", ds.Name)
	return nil
}
