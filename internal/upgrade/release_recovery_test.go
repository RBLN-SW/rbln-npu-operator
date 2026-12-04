package upgrade

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/RBLN-SW/rbln-npu-operator/api/v1beta1"
	"github.com/RBLN-SW/rbln-npu-operator/internal/consts"
)

func releaseRecoveryNode(phase string) *NodeUpgradeState {
	n := newNodeUpgradeState("worker", phase, "")
	n.Node.Spec.Unschedulable = true
	n.Node.Annotations = map[string]string{consts.DriverManagerCordonClaimAnnotation: consts.OperatorCordonClaimValue}
	n.DriverPod.Namespace = "operator"
	n.DriverPod.UID = "driver-uid"
	n.DriverPod.Spec.InitContainers = []corev1.Container{{
		Name: consts.DriverManagerInitContainerName, Args: []string{"reconcile-driver-state", "--driver-version=4.0.2"},
	}}
	n.DriverDaemonSet.Spec.Template.Spec = *n.DriverPod.Spec.DeepCopy()
	n.DriverPod.Status.Phase = corev1.PodRunning
	n.DriverPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "driver", Ready: true}}
	return n
}

func releaseSnapshot(n *NodeUpgradeState) *ClusterUpgradeState {
	return newClusterState(map[string][]*NodeUpgradeState{n.Node.Labels[UpgradeStateLabelKey]: {n}})
}

func TestReleaseRequestRacingWithCompletion(t *testing.T) {
	for _, phase := range []string{UpgradeStateValidationRequired, UpgradeStateUncordonRequired} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			n := releaseRecoveryNode(phase)
			m := newTestManager(t, withValidationEnabled())
			injected := false
			provider, _ := newEventTestProvider(t, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if injected {
						return c.Patch(ctx, obj, patch, opts...)
					}
					injected = true
					node := &corev1.Node{}
					if err := c.Get(ctx, client.ObjectKeyFromObject(obj), node); err != nil {
						return err
					}
					node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] = managerSafeLoadRequest
					if err := c.Update(ctx, node); err != nil {
						return err
					}
					err := c.Patch(ctx, obj, patch, opts...)
					if !apierrors.IsConflict(err) {
						t.Fatalf("late request did not conflict with completion: %v", err)
					}
					return err
				},
			})
			m.nodeUpgradeStateProvider, m.k8sClient = provider, provider.K8sClient
			registerNodes(t, m, n.Node)
			if err := m.k8sClient.Create(ctx, n.DriverPod); err != nil {
				t.Fatal(err)
			}
			var err error
			if phase == UpgradeStateValidationRequired {
				err = m.ProcessValidationRequiredNodes(ctx, releaseSnapshot(n), ValidationOptions{})
			} else {
				err = m.ProcessUncordonRequiredNodes(ctx, releaseSnapshot(n))
			}
			if err != nil {
				t.Fatal(err)
			}
			stored, err := provider.GetNode(ctx, n.Node.Name)
			if err != nil {
				t.Fatal(err)
			}
			if !injected || !stored.Spec.Unschedulable || !managerWaitingForLoad(stored) || stored.Labels[UpgradeStateLabelKey] != UpgradeStateCordonRequired {
				t.Fatalf("lost cordon or request after conflict: %+v", stored)
			}
		})
	}
}

func TestReleaseRecoveryUsesEvictionPolicyAndKeepsBlockedNodeIsolated(t *testing.T) {
	ctx := t.Context()
	n := releaseRecoveryNode(UpgradeStateValidationRequired)
	n.DriverPod.Status = corev1.PodStatus{Phase: corev1.PodPending}
	n.Node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] = managerSafeLoadRequest
	n.Node.Annotations[UpgradeValidationStartTimeAnnotationKey] = "1"
	blocker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "workloads"},
		Spec:       corev1.PodSpec{NodeName: n.Node.Name, Containers: []corev1.Container{{Name: "job", Image: "job"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	m := newTestManager(t, withPodDeletionEnabled(), withValidationEnabled())
	cs := k8sfake.NewClientset(blocker)
	pm := NewPodManager(cs, m.nodeUpgradeStateProvider, func(p corev1.Pod) bool { return p.Name == blocker.Name })
	m.k8sInterface, m.podManager = cs, pm
	registerNodes(t, m, n.Node)
	if err := m.k8sClient.Create(ctx, n.DriverPod); err != nil {
		t.Fatal(err)
	}

	policy := &v1beta1.DriverUpgradePolicySpec{AutoUpgrade: true, MaxParallelUpgrades: 1, PodDeletion: &v1beta1.PodDeletionSpec{Force: false}}
	step := func(want string) {
		t.Helper()
		if err := m.ApplyState(ctx, releaseSnapshot(n), policy, "", ValidationOptions{}); err != nil {
			t.Fatal(err)
		}
		waitEvictionFinished(t, pm, n.Node.Name)
		var err error
		n.Node, err = m.nodeUpgradeStateProvider.GetNode(ctx, n.Node.Name)
		if err != nil {
			t.Fatal(err)
		}
		if n.Node.Labels[UpgradeStateLabelKey] != want {
			t.Fatalf("state=%s, want %s", n.Node.Labels[UpgradeStateLabelKey], want)
		}
		if want != UpgradeStateDone && !n.Node.Spec.Unschedulable {
			t.Fatalf("released scheduling in %s", want)
		}
	}
	step(UpgradeStateCordonRequired)
	if n.Node.Annotations[UpgradeValidationStartTimeAnnotationKey] != "" {
		t.Fatal("inherited the old validation deadline")
	}
	step(UpgradeStateWaitForJobsRequired)
	step(UpgradeStatePodDeletionRequired)
	step(UpgradeStateFailed)
	step(UpgradeStateFailed)
	if !managerWaitingForLoad(n.Node) || !IsInProgressUpgradeState(n.Node.Labels[UpgradeStateLabelKey]) ||
		n.Node.Annotations[UpgradeFailureStepAnnotationKey] != UpgradeStatePodDeletionRequired ||
		n.Node.Annotations[UpgradeFailureReasonAnnotationKey] == "" {
		t.Fatalf("missing blocked recovery evidence: %+v", n.Node)
	}

	if err := cs.CoreV1().Pods(blocker.Namespace).Delete(ctx, blocker.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := m.nodeUpgradeStateProvider.SetNodeUpgradeAnnotation(ctx, n.Node, UpgradeRequestedAnnotationKey, trueString); err != nil {
		t.Fatal(err)
	}
	step(UpgradeStateUpgradeRequired)
	step(UpgradeStateCordonRequired)
	step(UpgradeStateWaitForJobsRequired)
	step(UpgradeStatePodDeletionRequired)
	step(UpgradeStatePodRestartRequired)
	if !managerWaitingForLoad(n.Node) {
		t.Fatal("acknowledged before restart")
	}
	step(UpgradeStatePodRestartRequired)
	if managerWaitingForLoad(n.Node) {
		t.Fatal("manager still waiting after successful eviction")
	}

	n.DriverPod.Status.Phase = corev1.PodRunning
	n.DriverPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "driver", Ready: true}}
	if err := m.k8sClient.Status().Update(ctx, n.DriverPod); err != nil {
		t.Fatal(err)
	}
	step(UpgradeStateValidationRequired)
	step(UpgradeStateUncordonRequired)
	step(UpgradeStateDone)
	if n.Node.Spec.Unschedulable || claimedCordon(n.Node) {
		t.Fatal("successful recovery left the operator cordon")
	}
}

func TestReleaseUncordonChecksLivePodAndOwnership(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		ready, foreign, requestor bool
		wantPhase                 string
	}{
		{"main restarted", false, false, false, UpgradeStateValidationRequired},
		{"administrator cordon", true, true, false, UpgradeStateDone},
		{"requestor controls scheduling", true, false, true, UpgradeStateUncordonRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := releaseRecoveryNode(UpgradeStateUncordonRequired)
			if tc.foreign {
				delete(n.Node.Annotations, consts.DriverManagerCordonClaimAnnotation)
				n.Node.Annotations[UpgradeInitialStateAnnotationKey] = trueString
			}
			if tc.requestor {
				n.Node.Annotations[UpgradeRequestorModeAnnotationKey] = ""
			}
			m := newTestManager(t)
			registerNodes(t, m, n.Node)
			live := n.DriverPod.DeepCopy()
			live.Status.ContainerStatuses[0].Ready = tc.ready
			if err := m.k8sClient.Create(t.Context(), live); err != nil {
				t.Fatal(err)
			}
			if err := m.ProcessUncordonRequiredNodes(t.Context(), releaseSnapshot(n)); err != nil {
				t.Fatal(err)
			}
			stored, err := m.nodeUpgradeStateProvider.GetNode(t.Context(), n.Node.Name)
			if err != nil {
				t.Fatal(err)
			}
			if !stored.Spec.Unschedulable || stored.Labels[UpgradeStateLabelKey] != tc.wantPhase {
				t.Fatalf("unexpected node %+v", stored)
			}
		})
	}
}

func TestManagerRequestSurvivesStaleAcknowledgementAndLostCordon(t *testing.T) {
	for _, tc := range []struct {
		name, phase, observed, wantPhase string
		cordoned                         bool
	}{
		{"legacy request replaced during validation", UpgradeStateValidationRequired, "true", UpgradeStateValidationRequired, true},
		{"cordon lost before restart grant", UpgradeStatePodRestartRequired, managerSafeLoadRequest, UpgradeStateCordonRequired, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestManager(t)
			n := releaseRecoveryNode(tc.phase)
			n.Node.Spec.Unschedulable = tc.cordoned
			n.Node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] = managerSafeLoadRequest
			registerNodes(t, m, n.Node)
			seen := n.Node.DeepCopy()
			seen.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey] = tc.observed
			if err := m.unblockDriverLoad(t.Context(), seen); err != nil {
				t.Fatal(err)
			}
			node, err := m.nodeUpgradeStateProvider.GetNode(t.Context(), n.Node.Name)
			if err != nil {
				t.Fatal(err)
			}
			if !managerWaitingForLoad(node) || node.Labels[UpgradeStateLabelKey] != tc.wantPhase {
				t.Fatalf("request=%q phase=%q", node.Annotations[UpgradeWaitForSafeDriverLoadAnnotationKey], node.Labels[UpgradeStateLabelKey])
			}
		})
	}
}
