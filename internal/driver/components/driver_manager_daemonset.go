package components

import (
	"context"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	kapierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rebellionsaiv1alpha1 "github.com/RBLN-SW/rbln-npu-operator/api/v1alpha1"
	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
	k8sutil "github.com/RBLN-SW/rbln-npu-operator/internal/utils/k8s"
)

// handleDaemonSet creates or updates one pool's DaemonSet. deferCreate skips
// creating one that does not exist yet, for the pass where a stale DaemonSet
// was kept: the kept one still schedules onto this pool's nodes, and two driver
// installers on one host is exactly what the reap ordering exists to prevent.
// Updating an existing DaemonSet stays safe -- its pods already own those
// nodes, and OnDelete means the update replaces none of them.
func (h *driverManagerPatcher) handleDaemonSet(
	ctx context.Context, owner *rebellionsaiv1alpha1.RBLNDriver, pool nodePool, imagePath string, deferCreate bool,
) error {
	podSpec := h.buildDriverPodSpec(pool, imagePath)

	ds := k8sutil.NewDaemonSetBuilder(h.instanceName+"-"+pool.name, h.namespace).
		WithLabels(h.driverManagerLabels(pool)).
		WithLabelSelectors(h.driverManagerLabels(pool)).
		WithAnnotations(h.desiredSpec.Annotations).
		WithPodSpec(podSpec).
		WithUpdateStrategy(appsv1.DaemonSetUpdateStrategy{
			Type: appsv1.OnDeleteDaemonSetStrategyType,
		}).
		Build()

	if err := ctrl.SetControllerReference(owner, ds, h.scheme); err != nil {
		return err
	}

	if pool.kmdVersion != "" {
		stampKMDVersion(ds, pool.kmdVersion)
	} else {
		stampLegacyDriverDigest(ds)
	}
	stampTemplateHash(ds)

	current, err := h.getDaemonSet(ctx, ds.Name)
	if err != nil {
		if !kapierrors.IsNotFound(err) {
			return err
		}
		if deferCreate {
			h.log.V(consts.VDebug).Info("Deferring pool DaemonSet creation; a stale DaemonSet was kept this pass",
				"pool", pool.name)
			return nil
		}
		if err := h.client.Create(ctx, ds); err != nil {
			h.log.Error(err, "Failed to create DaemonSet")
			return err
		}
		h.log.Info("Reconciled DaemonSet", "namespace", ds.Namespace, "name", ds.Name, "result", "created")
		return nil
	}

	// Never adopt or update a DaemonSet labeled for a different instance: the
	// hash check below has no idea this object belongs to someone else, and
	// would happily repoint its ownerReferences, instance label, and selector
	// onto this instance's driver.
	if existingInstance := current.Labels[driverManagerInstanceLabelKey]; existingInstance != h.instanceName {
		return fmt.Errorf("DaemonSet %s/%s name collision: owned by instance %q, refusing to adopt for instance %q",
			ds.Namespace, ds.Name, existingInstance, h.instanceName)
	}

	if h.shouldSkipDaemonSetUpdate(current, ds) {
		return nil
	}

	ds.SetResourceVersion(current.GetResourceVersion())
	ds.SetFinalizers(current.GetFinalizers())
	if err := h.client.Update(ctx, ds); err != nil {
		h.log.Error(err, "Failed to update DaemonSet")
		return err
	}
	h.log.Info("Reconciled DaemonSet", "namespace", ds.Namespace, "name", ds.Name, "result", "updated")
	return nil
}

func stampKMDVersion(ds *appsv1.DaemonSet, version string) {
	stamp := map[string]string{consts.DriverKMDVersionAnnotation: version}
	ds.Annotations = k8sutil.MergeMaps(ds.Annotations, stamp)
	ds.Spec.Template.Annotations = k8sutil.MergeMaps(ds.Spec.Template.Annotations, stamp)
	manager := &ds.Spec.Template.Spec.InitContainers[0]
	// The flag also makes an older manager stop before running its legacy
	// uninstall logic. An env var alone would be silently ignored.
	manager.Args = append(manager.Args, "--kmd-version=$(RBLN_TARGET_KMD_VERSION)")
	manager.Env = append(manager.Env, corev1.EnvVar{Name: "RBLN_TARGET_KMD_VERSION", ValueFrom: &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.annotations['" + consts.DriverKMDVersionAnnotation + "']"},
	}})
	driver := &ds.Spec.Template.Spec.Containers[0]
	// These values belong to the image or to the separate RDS container.
	driver.Env = slices.DeleteFunc(driver.Env, func(e corev1.EnvVar) bool {
		return e.Name == driverConfigDigestEnv || e.Name == "KMD_VERSION" || e.Name == rdsBindingEnvName
	})
}

func stampLegacyDriverDigest(ds *appsv1.DaemonSet) {
	driverConfigDigest := k8sutil.GetObjectHash(ds.Spec.Template.Spec.Containers)
	digestEnv := corev1.EnvVar{Name: driverConfigDigestEnv, Value: driverConfigDigest}
	ds.Spec.Template.Spec.InitContainers[0].Env = upsertEnvVar(ds.Spec.Template.Spec.InitContainers[0].Env, digestEnv)
	// The driver container records the digest in the host's rbln-driver.state
	// after a successful install, which is what lets k8s-driver-manager skip
	// the reinstall on the next pod start. Stamped only after the hash above
	// is taken: the hash covers this very container, so a digest inside its
	// env would be an input to itself.
	for i := range ds.Spec.Template.Spec.Containers {
		if ds.Spec.Template.Spec.Containers[i].Name == driverManagerContainer {
			ds.Spec.Template.Spec.Containers[i].Env = upsertEnvVar(ds.Spec.Template.Spec.Containers[i].Env, digestEnv)
		}
	}
	ds.Annotations = k8sutil.MergeMaps(ds.Annotations, map[string]string{
		driverLastAppliedHashAnnotation: driverConfigDigest,
	})
}

func (h *driverManagerPatcher) getDaemonSet(ctx context.Context, name string) (*appsv1.DaemonSet, error) {
	current := &appsv1.DaemonSet{}
	err := h.client.Get(ctx, client.ObjectKey{Name: name, Namespace: h.namespace}, current)
	if err != nil {
		return nil, err
	}
	return current, nil
}

// stampTemplateHash records the hash of the desired pod spec on the DaemonSet
// and on its pod template. It is the update gate: unlike DRIVER_CONFIG_DIGEST,
// which identifies the legacy install, this hash covers the whole pod spec
// so that init-container, volume
// and scheduling changes still reach the DaemonSet. The pod template copy is
// what the upgrade controller reads off a running pod to decide whether an
// admitted node's pod must be recreated. The stamp lives in template metadata,
// outside the hashed spec, so stamping does not feed back into the hash.
func stampTemplateHash(ds *appsv1.DaemonSet) string {
	hash := k8sutil.GetObjectHash(ds.Spec.Template.Spec)
	stamp := map[string]string{driverLastAppliedTemplateHashAnnotation: hash}
	ds.Annotations = k8sutil.MergeMaps(ds.Annotations, stamp)
	ds.Spec.Template.Annotations = k8sutil.MergeMaps(ds.Spec.Template.Annotations, stamp)
	return hash
}

// shouldSkipDaemonSetUpdate compares the desired template hash with the ones
// stamped on the last applied DaemonSet and its pod template. The stored
// object cannot be compared directly: the API server fills defaults the
// operator never renders. A DaemonSet missing either stamp is updated once so
// it gets stamped.
func (h *driverManagerPatcher) shouldSkipDaemonSetUpdate(current, desired *appsv1.DaemonSet) bool {
	if current == nil {
		return false
	}
	desiredHash := desired.Annotations[driverLastAppliedTemplateHashAnnotation]
	if current.Spec.Template.Annotations[consts.DriverKMDVersionAnnotation] != desired.Spec.Template.Annotations[consts.DriverKMDVersionAnnotation] ||
		current.Annotations[consts.DriverKMDVersionAnnotation] != desired.Annotations[consts.DriverKMDVersionAnnotation] ||
		current.Annotations[driverLastAppliedTemplateHashAnnotation] != desiredHash ||
		current.Spec.Template.Annotations[driverLastAppliedTemplateHashAnnotation] != desiredHash {
		return false
	}

	h.log.V(consts.VDebug).Info(
		"Skip DaemonSet update: pod template unchanged",
		"namespace", current.Namespace,
		"name", current.Name,
		"hash", desiredHash,
	)
	return true
}

func (h *driverManagerPatcher) driverManagerLabels(pool nodePool) map[string]string {
	return map[string]string{
		driverManagerAppNameLabelKey:  consts.OperatorName,
		driverManagerAppLabelKey:      h.name,
		driverManagerNodePoolLabelKey: pool.name,
		driverManagerInstanceLabelKey: h.instanceName,
	}
}

// findStaleDaemonSets returns this instance's DaemonSets whose node pool no
// longer has any matching nodes (e.g. after a kernel upgrade, or a pool
// rename). desiredPoolNames holds pool-name label values -- the same key each
// DaemonSet is matched on below -- so callers pass the set directly rather than
// a []nodePool; a nil set makes every DaemonSet this instance owns stale.
//
// Split from the delete so callers can find out whether anything is stale
// before deciding to reap: while a pool is unrenderable, a stale DaemonSet can
// be the only driver its nodes have.
func (h *driverManagerPatcher) findStaleDaemonSets(
	ctx context.Context,
	desiredPoolNames map[string]struct{},
) ([]*appsv1.DaemonSet, error) {
	existingDSList := &appsv1.DaemonSetList{}
	if err := h.client.List(ctx, existingDSList,
		client.InNamespace(h.namespace),
		client.MatchingLabels(map[string]string{
			driverManagerAppLabelKey:      h.name,
			driverManagerInstanceLabelKey: h.instanceName,
		}),
	); err != nil {
		return nil, fmt.Errorf("list existing driver DaemonSets: %w", err)
	}

	stale := make([]*appsv1.DaemonSet, 0, len(existingDSList.Items))
	for i := range existingDSList.Items {
		ds := &existingDSList.Items[i]
		if ds.GetDeletionTimestamp() != nil {
			// Already being deleted (e.g. stuck Terminating behind a
			// third-party finalizer) -- re-issuing Delete on it every pass
			// is a harmless but pointless API call.
			continue
		}
		if _, desired := desiredPoolNames[ds.Labels[driverManagerNodePoolLabelKey]]; desired {
			continue
		}
		stale = append(stale, ds)
	}
	return stale, nil
}

func (h *driverManagerPatcher) reapDaemonSets(ctx context.Context, stale []*appsv1.DaemonSet) error {
	for _, ds := range stale {
		h.log.Info("Deleting stale DaemonSet for removed node pool",
			"namespace", ds.Namespace,
			"name", ds.Name,
			"nodePool", ds.Labels[driverManagerNodePoolLabelKey],
		)
		// Foreground: a background delete drops the object immediately
		// while its pods are still terminating, so an in-progress reap
		// reads as finished. Not an interlock -- Patch creates the
		// successor in this same call, so a pool rename still overlaps
		// the old and new driver pods on a node.
		if err := h.client.Delete(ctx, ds,
			client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil && !kapierrors.IsNotFound(err) {
			return fmt.Errorf("delete stale DaemonSet %s/%s: %w", ds.Namespace, ds.Name, err)
		}
	}
	return nil
}

func (h *driverManagerPatcher) startupProbeConfigMapName() string {
	// A retained or OnDelete template must keep its matching probe even if
	// another pool or driver instance reconciles a newer version first.
	return fmt.Sprintf("%s-%s", h.startupProbeVolumeName(), k8sutil.GetObjectHash(driverStartupProbeData())[:16])
}

func (h *driverManagerPatcher) startupProbeVolumeName() string {
	// Only the Pod-level ConfigMap reference changes with probe content;
	// keeping the mount name stable avoids changing the driver config digest.
	return fmt.Sprintf("%s-%s", h.name, startupProbeConfigMapSuffix)
}

func upsertEnvVar(envs []corev1.EnvVar, target corev1.EnvVar) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == target.Name {
			envs[i] = target
			return envs
		}
	}
	return append(envs, target)
}
