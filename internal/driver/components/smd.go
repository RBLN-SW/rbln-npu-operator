package components

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	kapierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	rebellionsaiv1alpha1 "github.com/RBLN-SW/rbln-npu-operator/api/v1alpha1"
	rblnv1beta1 "github.com/RBLN-SW/rbln-npu-operator/api/v1beta1"
	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
	k8sutil "github.com/RBLN-SW/rbln-npu-operator/internal/utils/k8s"
)

// SmdPatcher reconciles the per-CR rbln-smd DaemonSet. Unlike the driver it is
// not partitioned into OS/kernel pools: one DaemonSet per RBLNDriver instance,
// selected onto that instance's owner-labeled nodes, with its image tag pinned
// to the driver's spec.version.
type SmdPatcher struct {
	basePatcher
	desiredSpec   *rebellionsaiv1alpha1.RBLNDriverSpec
	validatorSpec rblnv1beta1.ValidatorSpec
}

func NewSmdPatcher(
	client client.Client,
	apiReader client.Reader,
	log logr.Logger,
	namespace string,
	driver *rebellionsaiv1alpha1.RBLNDriver,
	scheme *runtime.Scheme,
	openshiftVersion string,
	validatorSpec rblnv1beta1.ValidatorSpec,
) (*SmdPatcher, error) {
	if driver == nil {
		return nil, fmt.Errorf("driver is nil")
	}
	return &SmdPatcher{
		basePatcher: basePatcher{
			client:           client,
			apiReader:        apiReader,
			log:              log,
			scheme:           scheme,
			name:             smdName,
			instanceName:     driver.Name,
			namespace:        namespace,
			openshiftVersion: openshiftVersion,
		},
		desiredSpec:   &driver.Spec,
		validatorSpec: validatorSpec,
	}, nil
}

// Patch reconciles the shared rbln-smd RBAC and this instance's DaemonSet.
// driverDeployed gates the DaemonSet on "this CR rendered at least one driver
// DaemonSet": smd runs only where the driver runs, and without a driver there
// is no version to align to.
func (h *SmdPatcher) Patch(ctx context.Context, owner *rebellionsaiv1alpha1.RBLNDriver, driverDeployed bool, poolRevisions map[types.UID]PoolRevision) error {
	if err := h.reconcileServiceAccount(ctx, owner); err != nil {
		return err
	}
	if err := h.reconcileOpenShiftRBAC(ctx, owner); err != nil {
		return err
	}
	if err := k8sutil.ReconcileNodePodReader(ctx, h.client, h.scheme, owner, h.namespace, h.name, h.name+"-driver-reader", false); err != nil {
		return err
	}

	if !driverDeployed {
		return h.deleteIfExists(ctx, &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: h.daemonSetName(), Namespace: h.namespace},
		})
	}

	version := strings.TrimSpace(h.desiredSpec.Version)
	if version == "" {
		// Driver DaemonSets can outlive a spec whose version was since
		// emptied; rendering here would fall back to :latest and break the
		// driver/smd version alignment this component exists for. Keep
		// whatever is running.
		h.log.V(consts.VDebug).Info("Driver version is empty; keeping the existing rbln-smd DaemonSet as-is",
			"driver", h.instanceName)
		return nil
	}

	// Migration from the RBLNClusterPolicy-owned rbln-daemon: that DaemonSet
	// binds the same host port, so delete it before creating ours — the
	// clusterpolicy controller's legacy cleanup also deletes it, but only this
	// ordering guarantees the two never overlap on a node.
	// TODO(remove after two releases): drop together with legacyRBLNDaemonName.
	if err := h.deleteIfExists(ctx, &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: legacyRBLNDaemonName, Namespace: h.namespace},
	}); err != nil {
		return err
	}

	return h.handleDaemonSet(ctx, owner, version, poolRevisions)
}

// Status reports the smd DaemonSet's readiness; nil when it does not exist.
// Uses apiReader so a Delete issued earlier in this same reconcile is
// observed rather than served stale from the informer cache.
func (h *SmdPatcher) Status(ctx context.Context) (*rebellionsaiv1alpha1.RBLNDriverSmdStatus, error) {
	ds := &appsv1.DaemonSet{}
	if err := h.apiReader.Get(ctx, client.ObjectKey{Name: h.daemonSetName(), Namespace: h.namespace}, ds); err != nil {
		if kapierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get rbln-smd DaemonSet: %w", err)
	}

	desired := ds.Status.DesiredNumberScheduled
	ready := ds.Status.NumberReady
	state := rebellionsaiv1alpha1.DriverPoolStateReady
	if desired == 0 || ready != desired || ds.Status.NumberUnavailable > 0 {
		state = rebellionsaiv1alpha1.DriverPoolStateProgressing
	}
	return &rebellionsaiv1alpha1.RBLNDriverSmdStatus{Desired: desired, Ready: ready, State: state}, nil
}

func (h *SmdPatcher) daemonSetName() string {
	return h.instanceName + "-" + smdDaemonSetSuffix
}

// smdLabels deliberately sets app.kubernetes.io/component to rbln-smd, not
// rbln-driver: the upgrade controller discovers driver DaemonSets by that
// exact component value and must never sweep smd into its state machine.
func (h *SmdPatcher) smdLabels() map[string]string {
	return map[string]string{
		driverManagerAppNameLabelKey:  consts.OperatorName,
		driverManagerAppLabelKey:      h.name,
		driverManagerInstanceLabelKey: h.instanceName,
	}
}

// smdNodeSelector pins smd pods to this instance's driver nodes. The owner
// label alone scopes the instance; npu.deploy.rbln-smd is additionally
// required so driver-manager can pause SMD while replacing a loaded driver.
// The key name is that binary's hardcoded contract — do not rename it here
// alone, and note that a driver-manager predating the rename never flips it.
func (h *SmdPatcher) smdNodeSelector() map[string]string {
	return map[string]string{
		driverManagerDeployLabelKey:    "true",
		consts.RBLNDriverOwnerLabelKey: h.instanceName,
		consts.RBLNDeploySmdLabelKey:   "true",
	}
}

func (h *SmdPatcher) handleDaemonSet(ctx context.Context, owner *rebellionsaiv1alpha1.RBLNDriver, version string, poolRevisions map[types.UID]PoolRevision) error {
	podSpec := h.buildPodSpec(version)
	labels := h.smdLabels()

	builder := k8sutil.NewDaemonSetBuilder(h.daemonSetName(), h.namespace)
	ds := builder.Build()

	res, err := controllerutil.CreateOrPatch(ctx, h.client, ds, func() error {
		// Never adopt a DaemonSet labeled for a different instance (same
		// guard as the driver pool DaemonSets).
		if ds.ResourceVersion != "" {
			if existing := ds.Labels[driverManagerInstanceLabelKey]; existing != h.instanceName {
				return fmt.Errorf("DaemonSet %s/%s name collision: owned by instance %q, refusing to adopt for instance %q",
					h.namespace, h.daemonSetName(), existing, h.instanceName)
			}
		}
		builder.
			WithLabels(labels).
			WithLabelSelectors(labels).
			WithPodSpec(podSpec).
			// OnDelete: a template change never replaces a running smd pod.
			// Each node advances only when its driver reaches the target revision.
			WithUpdateStrategy(appsv1.DaemonSetUpdateStrategy{
				Type: appsv1.OnDeleteDaemonSetStrategyType,
			})
		return ctrl.SetControllerReference(owner, ds, h.scheme)
	})
	if err != nil {
		h.log.Error(err, "Failed to reconcile rbln-smd DaemonSet")
		return err
	}
	k8sutil.LogReconcileResult(h.log, "Reconciled rbln-smd DaemonSet", res, "namespace", ds.Namespace, "name", ds.Name)
	return h.recoverSmdPods(ctx, ds, podSpec.Containers[0].Image, poolRevisions)
}

// An OnDelete SMD Pod can outlive a failed driver installation. Recover it
// after the local pool's target Driver Pod is serving. Other nodes in the
// same rollout may still be running the previous driver.
func (h *SmdPatcher) recoverSmdPods(ctx context.Context, ds *appsv1.DaemonSet, targetImage string, poolRevisions map[types.UID]PoolRevision) error {
	if len(poolRevisions) == 0 {
		return nil
	}
	var pods corev1.PodList
	if err := h.apiReader.List(ctx, &pods, client.InNamespace(h.namespace), client.MatchingLabels(h.smdLabels())); err != nil {
		return err
	}
	stale := make([]*corev1.Pod, 0)
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp == nil && p.Spec.NodeName != "" && metav1.IsControlledBy(p, ds) &&
			slices.ContainsFunc(p.Spec.Containers, func(c corev1.Container) bool { return c.Name == smdName && c.Image != targetImage }) {
			stale = append(stale, p)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	driverLabels := h.smdLabels()
	driverLabels[driverManagerAppLabelKey] = driverManagerName
	var drivers corev1.PodList
	if err := h.apiReader.List(ctx, &drivers, client.InNamespace(h.namespace), client.MatchingLabels(driverLabels)); err != nil {
		return err
	}
	readyNodes := make(map[string]bool)
	for i := range drivers.Items {
		p := &drivers.Items[i]
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		// During a pool handover, wait for a single active driver on the node.
		_, seen := readyNodes[p.Spec.NodeName]
		readyNodes[p.Spec.NodeName] = !seen && driverAtTargetRevision(p, poolRevisions)
	}
	for _, p := range stale {
		if readyNodes[p.Spec.NodeName] {
			err := h.client.Delete(ctx, p, client.Preconditions{UID: &p.UID, ResourceVersion: &p.ResourceVersion})
			if err != nil && !kapierrors.IsNotFound(err) {
				return fmt.Errorf("replace stale SMD Pod %s on %s: %w", p.Name, p.Spec.NodeName, err)
			}
			h.log.Info("Replacing stale SMD Pod after driver recovery", "pod", p.Name, "node", p.Spec.NodeName, "image", targetImage)
		}
	}
	return nil
}

func driverAtTargetRevision(p *corev1.Pod, poolRevisions map[types.UID]PoolRevision) bool {
	ref := metav1.GetControllerOf(p)
	if p.Status.Phase != corev1.PodRunning || ref == nil || ref.Kind != "DaemonSet" || ref.APIVersion != "apps/v1" {
		return false
	}
	target, ok := poolRevisions[ref.UID]
	if !ok || p.Annotations[consts.DriverTemplateHashAnnotation] != target.TemplateHash {
		return false
	}
	return slices.ContainsFunc(p.Spec.Containers, func(c corev1.Container) bool {
		return c.Name == driverManagerContainer && c.Image == target.DriverImage
	}) && slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func (h *SmdPatcher) buildPodSpec(version string) *corev1.PodSpec {
	initContainer := h.buildDriverReadyInitContainer()

	// No command override: every rbln-smd image ships an ENTRYPOINT pointing at
	// its own binary, so leaving it unset keeps the operator out of the way when
	// that path moves (it did once already: /opt/rebellions/bin/rbln_daemon →
	// /usr/bin/rbln-smd) instead of requiring a lockstep operator release.
	smdContainer := k8sutil.NewContainerBuilder().
		WithName(h.name).
		WithImage(k8sutil.ComposeImageReference(h.desiredSpec.Smd.Registry, h.desiredSpec.Smd.Image), version, h.desiredSpec.ImagePullPolicy).
		WithResources(corev1.ResourceRequirements{}, "250m", "40Mi").
		WithPorts([]corev1.ContainerPort{
			{
				Name:          smdPortName,
				ContainerPort: smdPort,
				Protocol:      corev1.ProtocolTCP,
			},
		}).
		WithSecurityContext(&corev1.SecurityContext{
			Privileged: ptr(true),
			RunAsUser:  ptr(int64(0)),
		}).
		WithVolumeMounts([]corev1.VolumeMount{
			{Name: smdVarRunVolumeName, MountPath: smdVarRunPath},
			{Name: hostSysVolumeName, MountPath: hostSysPath},
			{Name: smdDebugVolumeName, MountPath: smdDebugPath},
			{Name: smdLogVolumeName, MountPath: smdLogPath},
		}).
		Build()

	return k8sutil.NewPodSpecBuilder().
		WithServiceAccountName(h.name).
		WithHostNetwork(true).
		WithNodeSelector(h.smdNodeSelector()).
		WithTolerations(h.desiredSpec.Tolerations).
		WithImagePullSecrets(k8sutil.MergeImagePullSecrets(h.desiredSpec.ImagePullSecrets, h.validatorSpec.ImagePullSecrets)).
		WithPriorityClassName(h.desiredSpec.PriorityClassName).
		WithVolumes([]corev1.Volume{
			smdHostPathVolume(consts.ValidationsVolumeName, consts.ValidationsMountPath, corev1.HostPathDirectoryOrCreate),
			smdHostPathVolume(smdVarRunVolumeName, smdVarRunPath, corev1.HostPathDirectory),
			smdHostPathVolume(hostSysVolumeName, hostSysPath, corev1.HostPathDirectory),
			smdHostPathVolume(smdDebugVolumeName, smdDebugPath, corev1.HostPathDirectory),
			smdHostPathVolume(smdLogVolumeName, smdLogPath, corev1.HostPathDirectoryOrCreate),
		}).
		WithInitContainers([]*corev1.Container{initContainer}).
		WithContainers([]*corev1.Container{smdContainer}).
		WithTerminationGracePeriodSeconds(0).
		Build()
}

// The operator's validator checks the current driver container as well as
// its marker; a shell file-existence check would accept a crashed producer.
func (h *SmdPatcher) buildDriverReadyInitContainer() *corev1.Container {
	return k8sutil.NewContainerBuilder().
		WithName(smdInitContainerName).
		WithImage(k8sutil.ComposeImageReference(h.validatorSpec.Registry, h.validatorSpec.Image), h.validatorSpec.Version, h.validatorSpec.ImagePullPolicy).
		WithCommands([]string{"rbln-validator"}).
		WithArgs([]string{"driver-ready"}).
		WithEnvs(k8sutil.NodeIdentityEnv()).
		WithSecurityContext(&corev1.SecurityContext{Privileged: ptr(true)}).
		WithVolumeMounts([]corev1.VolumeMount{
			{
				Name:             consts.ValidationsVolumeName,
				MountPath:        consts.ValidationsMountPath,
				MountPropagation: ptr(corev1.MountPropagationHostToContainer),
			},
		}).
		Build()
}

func smdHostPathVolume(name, path string, hostPathType corev1.HostPathType) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
			Path: path, Type: ptr(hostPathType),
		}},
	}
}
