package upgrade

import (
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
)

// Any nonempty value means the driver is waiting, including older integrations.
func waitingForDriverLoad(node *corev1.Node) bool {
	return node != nil && node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] != ""
}

func managerWaitingForLoad(node *corev1.Node) bool {
	return node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] == managerSafeLoadRequest
}

func usesReleasePreparation(n *NodeUpgradeState) bool {
	return managerWaitingForLoad(n.Node) || (n.DriverPod != nil &&
		strings.HasPrefix(driverRevision(n.DriverPod.Spec.InitContainers), driverReleaseRevisionPrefix))
}

func (m *ClusterUpgradeStateManagerImpl) unblockDriverLoad(ctx context.Context, node *corev1.Node) error {
	if !waitingForDriverLoad(node) {
		return nil
	}
	phase := node.Labels[UpgradeStateLabelKey]
	request := node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey]
	return m.nodeUpgradeStateProvider.mutate(ctx, node, &phase, func(live *corev1.Node) bool {
		if live.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] != request {
			return false
		}
		if request == managerSafeLoadRequest {
			if phase != UpgradeStatePodRestartRequired {
				return false
			}
			if !live.Spec.Unschedulable {
				startRecoveryDrain(live)
				return true
			}
		}
		delete(live.Annotations, UpgradeWaitForSafeDriverLoadAnnotationKey)
		return true
	})
}

// A reboot or replacement can invalidate a completed drain during validation
// or just before scheduling reopens. Retain the slot and the manager's request
// until the normal cordon, job wait and eviction have succeeded again.
func startRecoveryDrain(node *corev1.Node) {
	if node.Spec.Unschedulable && cordonOwnerOf(node) == cordonOwnedByLegacyOperator {
		node.Annotations[consts.DriverManagerCordonClaimAnnotation] = consts.OperatorCordonClaimValue
	}
	delete(node.Annotations, UpgradeValidationStartTimeAnnotationKey)
	delete(node.Annotations, UpgradePodRestartStartTimeAnnotationKey)
	node.Labels[UpgradeStateLabelKey] = UpgradeStateCordonRequired
}

func (m *ClusterUpgradeStateManagerImpl) currentDriverReady(ctx context.Context, pod *corev1.Pod) (bool, error) {
	if pod == nil {
		return false, nil
	}
	current := &corev1.Pod{}
	if err := m.k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return current.UID == pod.UID && current.DeletionTimestamp == nil && driverPodReady(current), nil
}

func (m *ClusterUpgradeStateManagerImpl) validateDriverRelease(ctx context.Context, n *NodeUpgradeState, options ValidationOptions) error {
	done := false
	if !managerWaitingForLoad(n.Node) {
		ready, err := m.currentDriverReady(ctx, n.DriverPod)
		if err != nil {
			return err
		}
		switch {
		case !ready:
			err = handleValidationTimeout(ctx, m.nodeUpgradeStateProvider, n.Node)
		case m.IsValidationEnabled():
			done, err = m.validationManager.Validate(ctx, n.Node, options)
		default:
			done = true
		}
		if err != nil {
			return err
		}
	}
	return m.finishReleasePhase(ctx, n, UpgradeStateValidationRequired, done)
}

// Read the driver Pod after reading the Node and retry both on a conflict.
// In particular the live request check, state transition and cordon release
// share one resourceVersion, including when the validator was already Ready.
func (m *ClusterUpgradeStateManagerImpl) finishReleasePhase(ctx context.Context, n *NodeUpgradeState, phase string, complete bool) error {
	return m.nodeUpgradeStateProvider.mutateChecked(ctx, n.Node, &phase, func(live *corev1.Node) (bool, error) {
		if managerWaitingForLoad(live) {
			startRecoveryDrain(live)
			return true, nil
		}
		if !complete {
			return false, nil
		}
		ready, err := m.currentDriverReady(ctx, n.DriverPod)
		if err != nil {
			return false, err
		}
		if !ready {
			// A main-container restart can recover without a new manager init.
			// Keep scheduling closed and let the validation deadline bound it.
			if phase == UpgradeStateUncordonRequired {
				live.Labels[UpgradeStateLabelKey] = UpgradeStateValidationRequired
				return true, nil
			}
			return false, nil
		}
		if phase != UpgradeStateUncordonRequired {
			delete(live.Annotations, UpgradeValidationStartTimeAnnotationKey)
			target := completionState(schedulingObservation(live))
			live.Labels[UpgradeStateLabelKey] = target
			if target == UpgradeStateDone || IsNodeInRequestorMode(live) {
				delete(live.Annotations, UpgradeInitialStateAnnotationKey)
			}
			return true, nil
		}
		if IsNodeInRequestorMode(live) {
			return false, nil
		}
		if claimedCordon(live) {
			live.Spec.Unschedulable = false
			delete(live.Annotations, consts.DriverManagerCordonClaimAnnotation)
			delete(live.Annotations, consts.DriverManagerEvictionBlockedAnnotation)
		}
		live.Labels[UpgradeStateLabelKey] = UpgradeStateDone
		return true, nil
	})
}
