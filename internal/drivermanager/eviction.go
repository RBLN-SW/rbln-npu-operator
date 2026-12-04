// Package drivermanager renders the driver pod init container's contract with
// rbln-k8s-driver-manager, including the NPU pod eviction policy.
package drivermanager

import (
	"encoding/json"
	"strconv"

	corev1 "k8s.io/api/core/v1"

	rblnv1beta1 "github.com/RBLN-SW/rbln-npu-operator/api/v1beta1"
	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
)

// NPUPodEvictionPolicy is what k8s-driver-manager is allowed to do when it has
// to empty a node of NPU pods itself: on the driver path while driver
// auto-upgrade is off (with it on, the binary defers to the upgrade controller
// and evicts nothing), and on the vfio path before it binds the node's NPUs to
// vfio-pci. The values mirror upgradePolicy.podDeletion so every eviction
// obeys one policy.
type NPUPodEvictionPolicy struct {
	Force              bool
	DeleteEmptyDirData bool
	// DeviceClass names the container-mode DRA DeviceClass whose claims mark a
	// pod as an NPU consumer.
	DeviceClass    string
	ResourceFilter rblnv1beta1.NPUResourceFilterSpec
}

// ResolveNPUPodEvictionPolicy reads the policy off the cluster policy spec.
// upgradePolicy.podDeletion is the source even though that block otherwise
// governs the operator-driven rollout: every eviction frees the same node for
// the same reason, and a node must not become unupgradable, or unconvertible
// to vm-passthrough, simply because auto-upgrade is off. autoUpgrade is
// deliberately not consulted. A nil spec keeps the strictest behaviour.
func ResolveNPUPodEvictionPolicy(spec *rblnv1beta1.RBLNClusterPolicySpec) NPUPodEvictionPolicy {
	policy := NPUPodEvictionPolicy{DeviceClass: consts.DRADeviceClass}
	if spec == nil {
		return policy
	}
	policy.ResourceFilter = spec.NPUResourceFilter
	upgradePolicy := spec.Driver.UpgradePolicy
	if upgradePolicy == nil || upgradePolicy.PodDeletion == nil {
		return policy
	}
	policy.Force = upgradePolicy.PodDeletion.Force
	policy.DeleteEmptyDirData = upgradePolicy.PodDeletion.DeleteEmptyDirData
	return policy
}

// NPUPodEvictionEnv renders the policy as the env vars k8s-driver-manager
// binds, with its eviction switched on. Both init containers render exactly
// this list, so the two cannot drift apart.
func NPUPodEvictionEnv(policy NPUPodEvictionPolicy) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "ENABLE_NPU_POD_EVICTION", Value: "true"},
		{Name: "NPU_POD_EVICTION_FORCE", Value: strconv.FormatBool(policy.Force)},
		{Name: "NPU_POD_EVICTION_DELETE_EMPTYDIR_DATA", Value: strconv.FormatBool(policy.DeleteEmptyDirData)},
		{Name: "NPU_POD_EVICTION_DEVICE_CLASS", Value: policy.DeviceClass},
	}
	return append(env, ResourceFilterEnv(policy.ResourceFilter)...)
}

// ResourceFilterEnv is shared by the device and driver manager pod templates.
func ResourceFilterEnv(filter rblnv1beta1.NPUResourceFilterSpec) []corev1.EnvVar {
	if len(filter.ExcludedExtendedResources) == 0 && len(filter.ExcludedDRADrivers) == 0 {
		return nil
	}
	value, _ := json.Marshal(filter) // the filter contains only lists of strings
	return []corev1.EnvVar{{Name: "NPU_RESOURCE_FILTER", Value: string(value)}}
}
