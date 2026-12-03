/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RBLNClusterPolicySpec defines the desired state of RBLNClusterPolicy
// +kubebuilder:object:generate=true
// +kubebuilder:validation:XValidation:rule="self.workloadType != 'vm-passthrough' || (has(self.deviceConfigManager) && self.deviceConfigManager.enabled)",message="deviceConfigManager.enabled must be true when workloadType is vm-passthrough"
// +kubebuilder:validation:XValidation:rule="self.workloadType != 'vm-passthrough' || self.sandboxDevicePlugin.enabled || (has(self.draKubeletPlugin) && self.draKubeletPlugin.enabled)",message="either sandboxDevicePlugin.enabled or draKubeletPlugin.enabled must be true when workloadType is vm-passthrough"
// +kubebuilder:validation:XValidation:rule="!(has(self.draKubeletPlugin) && self.draKubeletPlugin.enabled && self.sandboxDevicePlugin.enabled)",message="sandboxDevicePlugin.enabled and draKubeletPlugin.enabled are mutually exclusive: both advertise the same vfio-pci NPUs on vm-passthrough nodes"
// +kubebuilder:validation:XValidation:rule="!(has(self.draKubeletPlugin) && self.draKubeletPlugin.enabled && self.devicePlugin.enabled)",message="devicePlugin.enabled and draKubeletPlugin.enabled are mutually exclusive: both advertise the same NPUs as rebellions.ai/npu on container nodes"
type RBLNClusterPolicySpec struct {
	// NPUResourceFilter excludes exact names from NPU inventory and workload detection.
	// +optional
	NPUResourceFilter NPUResourceFilterSpec `json:"npuResourceFilter,omitempty"`

	// WorkloadType specifies the type of default workload.
	// +kubebuilder:validation:Enum=container;vm-passthrough
	// +kubebuilder:validation:Optional
	// +kubebuilder:default:=container
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Workload Type",xDescriptors="urn:alm:descriptor:com.tectonic.ui:select:container,urn:alm:descriptor:com.tectonic.ui:select:vm-passthrough"
	WorkloadType string `json:"workloadType"`

	// PodDefaults defines common configuration applied to all DaemonSet pods managed by this policy.
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Pod Defaults",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	PodDefaults *PodDefaultsSpec `json:"podDefaults,omitempty"`

	// SandboxDevicePlugin component spec
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Sandbox Device Plugin",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	SandboxDevicePlugin RBLNSandboxDevicePluginSpec `json:"sandboxDevicePlugin"`

	// DevicePlugin component spec
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Device Plugin",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	DevicePlugin RBLNDevicePluginSpec `json:"devicePlugin"`

	// DRAKubeletPlugin component spec
	// +kubebuilder:validation:Optional
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="DRA Kubelet Plugin",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	DRAKubeletPlugin RBLNDRAKubeletPluginSpec `json:"draKubeletPlugin,omitempty"`

	// DeviceConfigManager component spec
	// +kubebuilder:validation:Optional
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Device Config Manager",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	DeviceConfigManager RBLNDeviceConfigManagerSpec `json:"deviceConfigManager,omitempty"`

	// MetricsExporter component spec
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Metrics Exporter",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	MetricsExporter RBLNMetricsExporterSpec `json:"metricsExporter"`

	// NPUFeatureDiscovery component spec
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="NPU Feature Discovery",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	NPUFeatureDiscovery RBLNNPUFeatureDiscoverySpec `json:"npuFeatureDiscovery"`

	// ContainerToolkit component spec
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Container Toolkit",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	ContainerToolkit RBLNContainerToolkitSpec `json:"containerToolkit"`

	// Validator defines the spec for operator-validator daemonset
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="Validator",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	Validator ValidatorSpec `json:"validator,omitempty"`

	// Driver component spec
	Driver DriverSpec `json:"driver"`

	// RDS enables Rebellions Direct Storage (NPU direct NVMe access) on nodes
	// +kubebuilder:validation:Optional
	// +operator-sdk:csv:customresourcedefinitions:type=spec,displayName="RDS",xDescriptors="urn:alm:descriptor:com.tectonic.ui:advanced"
	RDS RBLNRDSSpec `json:"rds,omitempty"`
}

// NPUResourceFilterSpec applies to device configuration and driver upgrades.
type NPUResourceFilterSpec struct {
	// ExcludedExtendedResources removes exact, case-sensitive extended resource names.
	ExcludedExtendedResources []string `json:"excludedExtendedResources,omitempty"`
	// ExcludedDRADrivers removes allocations and inventory advertised by these exact DRA drivers.
	ExcludedDRADrivers []string `json:"excludedDRADrivers,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.state`
// +kubebuilder:printcolumn:name="Container",type=string,JSONPath=`.status.workloads[?(@.type=='container')].state`
// +kubebuilder:printcolumn:name="VM-Passthrough",type=string,JSONPath=`.status.workloads[?(@.type=='vm-passthrough')].state`
// +kubebuilder:printcolumn:name="Upgrade",type=string,JSONPath=`.status.driverUpgrade.progress`
// +kubebuilder:printcolumn:name="Upgrade-State",type=string,JSONPath=`.status.driverUpgrade.state`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +operator-sdk:csv:customresourcedefinitions:resources={{DaemonSet,v1,apps},{ConfigMap,v1,""},{Service,v1,""},{ServiceAccount,v1,""},{ClusterRole,v1,rbac.authorization.k8s.io},{ClusterRoleBinding,v1,rbac.authorization.k8s.io}}

// RBLNClusterPolicy is the Schema for the RBLNClusterPolicys API
type RBLNClusterPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RBLNClusterPolicySpec   `json:"spec,omitempty"`
	Status RBLNClusterPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName={"rcp","rblncp"}

// RBLNClusterPolicyList contains a list of RBLNClusterPolicy
type RBLNClusterPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RBLNClusterPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&RBLNClusterPolicy{}, &RBLNClusterPolicyList{})
}
