# NPU Driver Auto Upgrade

Driver replacement also includes VM workloads using the `vfio-npu.rebellions.ai`
DRA DeviceClass. Unresolved claim references or reads keep eviction pending;
they are not evidence that the node is free of device users. The DRA plugin
remains available until workload eviction and claim cleanup finish.

Driver-manager pauses the partition reconciler, invalidates `partition-ready`,
then stops NPU consumers and components before releasing VFIO bindings and
unloading the native module. Its VFIO cleanup leaves SR-IOV and native bindings
alone; it does not remove VFs or call SMD.

Device-config-manager starts through a driver-only `component-gate` init container.
It never waits for toolkit, partition, or VFIO readiness in that gate. VM
consumer gates also check the current managed driver installation. Existing
cordon ownership and rollout phases are retained.

For an unowned node with no active driver Pod, the binding gate lists
`RBLNDriver` configurations and checks their node selectors. A matching driver
keeps the gate waiting for assignment; no matching configuration permits the
unmanaged/host path even when `npu.deploy.driver=true`. The deploy label is an
eligibility flag, not proof that a managed driver is configured. DCM and VM
consumer gate service accounts need read-only `list` access to `rblndrivers`,
including standalone device-config-manager deployments. Other component gates do
not receive this permission. An API error never counts as an empty list.

Automatic upgrade validation follows the effective node workload (a valid node
label overrides the policy default). Container nodes wait for `operator-validator`;
VM nodes wait for the enabled `dra-kubelet-plugin` or `sandbox-device-plugin`.
Validation checks non-terminating, ready Pods in the operator namespace on the
target node. With DCM enabled it also waits for `NPUPartitionReady=True` and the
transition annotations to be cleared.
Missing/unready consumers or unfinished DCM work retain the existing validation
timeout.

This document covers the rollout the operator performs when `spec.driver.upgradePolicy.autoUpgrade` is `true`: how a node moves from the old driver to the new one, which policy options change that path, what happens when a step fails, and where to look while a rollout is running.

This document covers:

-   **Enabling auto upgrade**: the Helm values and the policy reference
-   **Upgrade flow**: the per-node state machine and where each option applies
-   **Skipped and failed nodes**: how a failed step is classified and how to retry it
-   **Monitoring**: the `RBLNClusterPolicy` status, conditions, node annotations, and events

------------------------------------------------------------------------

## Enabling Auto Upgrade

The driver DaemonSet uses the `OnDelete` update strategy, so a new driver image changes nothing on a node until its driver pod is deleted. With `autoUpgrade: true` the operator deletes it: the node is cordoned, NPU workloads are moved off, the driver pod is replaced, validated, and uncordoned. `maxParallelUpgrades` nodes go through this at a time.

A node enters a rollout when its driver Pod and the desired DaemonSet carry different driver revisions (the requested driver release for 4.x, the driver-container configuration digest for 3.x), or when it carries the annotation `rebellions.ai/npu-driver-upgrade-requested=true`. Changes that leave the driver container's spec alone, such as a new `k8s-driver-manager` image, an init container environment variable or a toleration, update the DaemonSet but start no rollout. Each node picks them up the next time its driver pod is recreated: at the next driver rollout, or on request through the annotation above, which recreates the pod whenever any part of its template is out of date.

Setting `autoUpgrade` back to `false` clears `status.driverUpgrade` and its conditions, removes the state label and the rollout's bookkeeping annotations from every node, and returns nodes caught mid-rollout to service by lifting the cordon the rollout took. A cordon that was already on the node before the rollout admitted it is left in place. A node parked in `upgrade-failed` is left alone entirely: it keeps its label, its `npu-driver-upgrade-failure-reason` annotation and its cordon, so that the next rollout retries it as a parked node and knows the cordon is its own to lift. Deleting the last `RBLNClusterPolicy` does the same.

```yaml
driver:
  upgradePolicy:
    autoUpgrade: true
    maxParallelUpgrades: 1
    podRestartTimeoutSeconds: 1800
    waitForCompletion:
      podSelector: ""
      timeoutSeconds: 0
    npuPodDeletion:
      force: false
      timeoutSeconds: 300
      deleteEmptyDirData: false
```

The keys above are chart values. In a `RBLNClusterPolicy` manifest the same block is `spec.driver.upgradePolicy`, where `npuPodDeletion` is named `podDeletion` — the name the operator uses when it names a knob in a skip reason.

> [!NOTE]
> The chart cannot express `0` for `podRestartTimeoutSeconds` or `npuPodDeletion.timeoutSeconds`: its template substitutes the default for an unset *or zero* value, so `podRestartTimeoutSeconds: 0` renders as `1800` and `npuPodDeletion.timeoutSeconds: 0` as `300`. The `0` meanings in the table below ("no timeout", "wait indefinitely") are reachable only by setting the field in a `RBLNClusterPolicy` manifest.

### Upgrade Policy Reference

| Setting | Description | Default |
|---------|-------------|:-------:|
| `autoUpgrade` | `true` = the operator performs the rollout described on this page | `false` |
| `maxParallelUpgrades` | Nodes upgraded concurrently. `0` = no limit | `1` |
| `podRestartTimeoutSeconds` | Time budget for the driver pod replacement. On expiry the node is marked `upgrade-failed`. `0` = no timeout | `1800` |
| `waitForCompletion.podSelector` | Label selector of pods to wait for before the node is touched. Empty = skip the wait | `""` |
| `waitForCompletion.timeoutSeconds` | Maximum wait; on expiry the upgrade proceeds. `0` = wait indefinitely | `0` |
| `npuPodDeletion.force` | `true` = also evict pods that have no controller | `false` |
| `npuPodDeletion.timeoutSeconds` | Maximum seconds for NPU pod eviction. `0` = wait indefinitely | `300` |
| `npuPodDeletion.deleteEmptyDirData` | `true` = also evict NPU pods that mount `emptyDir` volumes; their contents are lost. `false` = such a pod parks the node in `upgrade-skipped`, named in the skip reason | `false` |

> [!NOTE]
> `npuPodDeletion.force` and `npuPodDeletion.deleteEmptyDirData` apply even with `autoUpgrade: false`. With the workflow off, `k8s-driver-manager` empties the node itself when a driver Pod restart requires node preparation, and it obeys the same two settings. `timeoutSeconds` is the exception: it bounds only the operator's eviction, which has `upgrade-skipped` to fall back to. `k8s-driver-manager` has no such state and waits instead of giving up.
>
> PCI binding and container/VM transitions are managed by device-config-manager.
> Enable `deviceConfigManager.enabled` for VM nodes. Its reconcile loop handles
> NPU workload draining, SR-IOV changes and PCI rebinding.
>
> Driver installation still requires the chart's `driver.manager.image.tag` pin:
> versions up to v0.2.2 do not understand `NPU_POD_EVICTION_*` and may drain the whole node.

### Driver 4.x release preparation

For `RBLNDriver.spec.version` starting with `4.` or `v4.`, the operator renders
the usual per-family OS/kernel image tag and passes the release directly to
the manager, for example `reconcile-driver-state --driver-version=4.0.2`.
Use immutable releases within a node pool. The existing optional registry
existence check applies. Driver rollout admission compares the manager argument
in the current Pod with the argument in the desired DaemonSet. The PodSpec
hash tracks template changes independently, so a CPU request change updates
the OnDelete template and takes effect on the next Pod recreation. A matching
release restart leaves SMD running. An SMD-only template update takes effect
when its own OnDelete Pod is recreated.

The manager writes `/run/rbln/prepared-driver-version` on the host as its final
successful preparation step. A matching file and a live native module allow a
new driver Pod to proceed without cordon, eviction or changing the module or
its rootfs. A different release, an absent file, or an absent module enters
the normal preparation workflow, including the configured eviction policy.
With automatic upgrades enabled the manager waits for the controller's
safe-load acknowledgement. A reboot clears the file; recreating the entire
Pod after a failed install can repeat eviction if the module is still absent.

The file records completed node preparation. The current driver's startup
probe and validator establish readiness separately. Manual preparation
restores managed component labels and releases the manager's cordon before
the main container starts. The v4 driver image must check actual module and
export state, preserve active users on ordinary restarts, and defer destructive
work while a device is in use. RDS binding and firmware maintenance belong
to their respective owners. A different release can trigger workload eviction
even when its base kernel module is identical.

If a 4.x manager requests preparation again during validation or uncordon, the
operator keeps the rollout slot and repeats the cordon, job wait and NPU Pod
eviction. A blocked eviction while the manager is waiting parks the node in
`upgrade-failed` and keeps it cordoned. Remove the blocker and request a retry.
Scheduling reopens after the current driver Pod is Ready and validation succeeds.

Deploy a manager supporting `--driver-version` before switching a pool to
4.x, and keep that manager during a rollback to 3.x so it invalidates
preparation records across protocol changes. Check that the selected driver
image implements 4.x startup and shutdown behaviour. An older manager
rejects the new flag during init. When a v4 base pool absorbs a legacy RDS
pool, its template waits for that RDS DaemonSet and its Pods to terminate.

### Legacy driver Pod restarts without a driver change

For 3.x with `autoUpgrade: false`, `k8s-driver-manager` decides at every driver pod start whether the loaded kernel module has to be replaced. It compares the `DRIVER_CONFIG_DIGEST` the operator stamped into the pod with the digest recorded on the host in `/run/rbln/rbln-driver.state`. When the two match, the run skips the uninstall: no cordon, no NPU pod eviction, no module reload, and the running workloads are left alone. When the file is missing or differs, the run takes the full reinstall path.

The operator provides the plumbing for that file. The driver DaemonSet mounts the host directory `/run/rbln` (created if absent) into both containers, at `/run/rbln` in the `k8s-driver-manager` init container and at `/host/run/rbln` in `rbln-driver-container`, and passes `DRIVER_CONFIG_DIGEST` to both. The operator never writes the file itself; the write is the driver container's job, under the following contract:

-   **When:** immediately after the install pipeline succeeds — the module is loaded and the driver's readiness marker is about to be published. Nothing is written on any failure, so a failed install can never read as installed on the next start.
-   **What:** the value of the container's `DRIVER_CONFIG_DIGEST` environment variable, as a single line, to `/host/run/rbln/rbln-driver.state`.
-   **How:** write to a temporary file in the same directory, then `rename(2)` it over the final name, so a reader never sees a partial file.
-   **Lifetime:** `/run` is a tmpfs, so the file disappears on reboot together with the loaded module. That is the intended behaviour: after a reboot no module is loaded and the run installs unconditionally.

Until the driver image implements the write, every driver-manager run logs `No previous driver configuration found` and takes the reinstall path, so any driver pod restart with `autoUpgrade: false` costs a cordon, an NPU pod eviction and a module reload even when nothing about the driver changed.

### Driver Readiness Across Container Restarts

The shared `/run/rbln/validations/.driver-ctr-ready` file is an installation signal, not proof that its producer is still alive. Before every driver container start, an operator-provided wrapper clears that file and the pod-local install marker, then executes the driver entrypoint. A start marker in the container's own filesystem prevents the startup probe from accepting an old `emptyDir` install marker before the wrapper has run. The probe removes the shared marker on failure and publishes it only after the module and the current install marker are present. The existing `preStop` cleanup remains a best-effort shutdown path.

Consumers also check Kubernetes state. For containerized drivers, driver validation, the SMD init container, and container-mode component gates require one non-terminating driver Pod for the node's current driver owner, with its main driver container Running and Ready. API errors keep the gate closed. They do not wait for ClusterPolicy readiness, which depends on the consumers themselves. VFIO-mode gates retain their existing validation path. This gates component startup; it does not stop running NPU workloads when the driver container restarts.

Pre-installed host drivers do not require a driver CR or the manager's `pre-installed` label. Downstream component gates reuse the host probe result published in `driver-ready`: `IS_HOST_DRIVER=true` with driver root `/`. These already-privileged gates explicitly run as UID 0 to read the validator's root-owned `0600` record. This exception is allowed only when the node has no containerized driver owner and no active driver Pod (including a terminating Pod). A missing owner or Pod, the label alone, or an unreadable/malformed status file never proves a host installation. API lookup failures do not fall back to that record. SMD and container-install validation never use this host exception.

The installed digest record is preserved, as are downstream `driver-ready` and `toolkit-ready` files: deleting those files without rerunning their producing init containers could leave consumers waiting forever. Driver library validation reads through the host-root parent mount so a retained child-volume clone cannot stand in for the current host rootfs.

Deploy the operator and validator image from the same release. SMD's init container now uses the configured validator image and its `driver-ready` command, with both the driver and validator image-pull secrets. An older validator image lacking that command cannot start this init container. Readiness readers receive node-get access and Pod-list access scoped to the operator namespace; existing broader permissions required by individual components are unchanged.

The new main-container command changes `DRIVER_CONFIG_DIGEST` even if the driver image is unchanged. Use the maintenance-window and automatic-upgrade controls described below. Existing `OnDelete` driver and SMD Pods pick up the new gates when recreated. Driver Pods retain the probe revision referenced by their own template.

Startup probes use immutable ConfigMaps named with a hash of their data. The operator creates the matching ConfigMap before updating a DaemonSet's template reference. It leaves earlier revisions, including the legacy unversioned ConfigMap, untouched so an old template can still create compatible Pods when another pool updates, an image is missing, or reconciliation is interrupted. Old revisions remain until their owning driver CRs are deleted; do not remove a revision while a DaemonSet or Pod still references it. The volume-mount name stays stable: probe-only changes update the Pod template hash, not `DRIVER_CONFIG_DIGEST`, and do not initiate an automatic driver reinstall.

### Driver Rootfs Mount Propagation

Both containers mount the host's `/run/rbln` with `Bidirectional` propagation, at the paths described above. There is no separate `host-driver` volume or mount at the `driver/` child. The driver container exports its rootfs at that child, and sharing the parent lets both the export and its removal by `k8s-driver-manager` propagate to the host. Mounting the child as a separate hostPath would hide it behind a container volume mount, allowing cleanup to succeed inside the container while leaving the host rootfs mounted.

Like the state file, the export is the driver container's job, under the following contract:

-   **Where:** bind-mount the container's root filesystem, non-recursively, at `/host/run/rbln/driver`. Create the directory first: the driver DaemonSet creates only `/run/rbln` on the host. Other operands may already have created `/run/rbln/driver` as a plain directory, so tolerate an existing directory and never assume it is a mountpoint.
-   **Scope:** that child only. Propagation covers the whole `/run/rbln` parent, so any other mount placed under `/host/run/rbln`, and any unmount of the parent itself, reaches the host.
-   **Lifetime:** the export outlives the container. On the next pod start `k8s-driver-manager` removes the topmost mount at `/run/rbln/driver` before the driver container exports again, so each pod recreation removes one layer.

The state file remains `/run/rbln/rbln-driver.state` on the host, outside the exported rootfs. The install marker remains in the pod's `emptyDir` at `/run/rbln/driver-state/ready`, and the cross-component marker remains `/run/rbln/validations/.driver-ctr-ready`. No CRD fields, Helm values, digest algorithm or readiness conditions change. Containers already require privileged mode.

`DRIVER_CONFIG_DIGEST` hashes only `spec.containers`, including their `volumeMounts`; it excludes `initContainers` and pod-level `volumes`. The separate pod template hash covers the whole PodSpec. Changing only the init container would therefore leave the config digest unchanged, but this migration also removes the main driver container's child mount and changes its parent mount propagation. **Both hashes change even with the same driver image.**

With `autoUpgrade: true`, the config digest mismatch starts the existing upgrade workflow, subject to its scheduling and eviction policy. With `autoUpgrade: false`, the `OnDelete` DaemonSet leaves existing pods running; the next pod recreation applies the new layout and takes the changed-digest reinstall path. Restarting only the driver container in an existing pod does not update its volume mounts. Plan for NPU workload disruption when that reinstall occurs.

To control the migration:

1. If an immediate automatic rollout is not acceptable, set `autoUpgrade: false` before updating the operator. Existing pods keep the old layout until they are recreated; this is a way to schedule the change, not to apply it without a restart.
2. Before the first new-layout pod runs on a node, count the mounts at `/run/rbln/driver` in the host mount namespace, not inside the driver pod, and unmount any stacked layers down to zero. Updating the DaemonSet does not remove them, and each pod recreation removes only one, so a node that carries more than one layer has to be cleaned by hand first.
3. Recreate driver pods during a maintenance window, or re-enable automatic upgrades with the desired concurrency and eviction policy. Account for a driver reinstall and possible NPU workload eviction even when the driver image is unchanged.
4. On each migrated node, verify that the new pod uses only the shared parent and reaches readiness, that the exported rootfs is accessible on the host, and that the host has exactly one mount at `/run/rbln/driver`.

For custom integrations, update admission rules or pod mutations that refer to the removed `host-driver` volume or allow `Bidirectional` propagation only at the child path.

Rolling the operator back to the overlapping layout changes the digest again and restores the propagation defect. Schedule any resulting pod replacement as another reinstall.

------------------------------------------------------------------------

## Upgrade Flow

Each node advances through the states below one step at a time. The current state is the value of the node label `rebellions.ai/npu-driver-upgrade-state`.

| State | Action | Result on failure |
|:-----:|--------|:-----------------:|
| `upgrade-required` | Waits for a parallelism slot | N/A |
| `cordon-required` | Cordons the node | retried |
| `wait-for-jobs-required` | Waits until no pod matching `waitForCompletion.podSelector` is Running or Pending. Skipped when the selector is empty | proceeds on timeout |
| `pod-deletion-required` | Evicts the node's NPU pods, then moves to `pod-restart-required`. A pod the eviction cannot remove parks the node; see [Why a node is skipped](#why-a-node-is-skipped) | `upgrade-skipped` before replacement, or `upgrade-failed` while the 4.x manager waits for preparation |
| `pod-restart-required` | Deletes the driver pod and waits for the replacement to become Ready | `upgrade-failed` |
| `validation-required` | Waits up to 600 seconds for the DCM transition to complete (when enabled) and the workload's validator/consumer on the node: `operator-validator` for containers, the enabled DRA or sandbox device plugin for VMs | `upgrade-failed` |
| `uncordon-required` | Uncordons the node. A node that was already cordoned before the upgrade stays cordoned, unless that cordon was `k8s-driver-manager`'s own (see below) | retried |
| `upgrade-done` | Terminal until the next driver revision | N/A |

`maxParallelUpgrades` counts every node between `cordon-required` and `uncordon-required`, plus every node in `upgrade-failed`. Nodes in `upgrade-skipped` and `upgrade-done` do not count.

------------------------------------------------------------------------

## Skipped and Failed Nodes

A failed step parks the node in one of two states, chosen by where in the flow the failure happened.

| Aspect | `upgrade-skipped` | `upgrade-failed` |
|--------|-------------------|------------------|
| Failed step | Eviction, before the driver is touched | Pod restart or validation |
| Node | Uncordoned, back in service on the old driver | Stays cordoned |
| Parallelism slot | Released | Held until the node leaves the state |
| Reason | Annotation `rebellions.ai/npu-driver-upgrade-skip-reason` | Annotations `rebellions.ai/npu-driver-upgrade-failure-reason` and `rebellions.ai/npu-driver-upgrade-failure-step` |
| Event | `DriverUpgradeSkipped` (Warning) | `DriverUpgradeFailed` (Warning) |

There is no limit on skipped nodes; a rollout that ends with skipped nodes reports `PartiallyComplete`. Failed nodes reduce the effective parallelism by one each, and once `maxParallelUpgrades` of them accumulate no further node is admitted until one is resolved.

### Why a node is skipped

Only NPU pods are evicted. A pod counts as an NPU consumer when a regular or init container (including a native sidecar) requests or limits a positive quantity of a resource matching `rebellions.ai/npu*` or `rebellions.ai/RBLN-*`, or when it holds a matching DRA `ResourceClaim`. Only Running and Pending pods are considered. Direct, template-generated and scheduler-generated claim references are supported.

Allocated claims match drivers named `rebellions.ai` or ending in `.rebellions.ai`, or the configured driver or selected DeviceClass; an unselected `FirstAvailable` alternative does not make an allocated claim eligible. Pending claims match their requested classes, including `FirstAvailable` candidates. The fixed container-mode class is `npu.rebellions.ai`, the same value passed to `k8s-driver-manager` as `NPU_POD_EVICTION_DEVICE_CLASS`. Native and VFIO consumers are included because driver replacement releases VFIO bindings too. DeviceClasses bridged to a resource matching `rebellions.ai/npu*` or `rebellions.ai/RBLN-*` are additional hints; the fixed class remains usable when the API server does not persist the extended-resource bridge.

The Device Config Manager uses the same names for Pod selection, node allocatable resources and DRA ResourceSlices. For example, RDMA and NVMe resources can coexist under the `rebellions.ai/` domain. Custom extended resource names outside the two prefixes, including legacy `rebellions.ai/ATOM_CA25_PT`, fall outside automatic NPU detection.

Use the top-level Helm value below, or set `spec.npuResourceFilter` on the active RBLNClusterPolicy. Both lists default to empty. Entries are exact and case-sensitive. An excluded allocation driver also suppresses its selected class as evidence. Other devices in the same claim still count. Pending claims continue to use the existing class policy until a driver is known.

```yaml
npuResourceFilter:
  excludedExtendedResources: []
  excludedDRADrivers: []
```

Unresolved claim references or failed reads keep the operation pending instead of allowing driver replacement. Multiple references to the same claim are resolved once. The skip reason names the NPU pods that blocked eviction and how to clear them.

| Blocking NPU pod | Skip reason says | Remedy |
|------------------|------------------|--------|
| Mounts an `emptyDir` volume (for example `/dev/shm` for an inference server) | `use emptyDir volumes` | Set `npuPodDeletion.deleteEmptyDirData: true` to evict such pods (their `emptyDir` contents are lost), or move the workload and retry |
| Declares no controller | `declare no controller` | Set `npuPodDeletion.force: true`, or delete the pod and retry |
| Managed by a DaemonSet | `DaemonSet-managed` | Exclude the node from that DaemonSet and retry; an evicted DaemonSet pod is recreated on the node immediately, so no setting evicts it |
| Protected by a PodDisruptionBudget | `pod eviction failed: ... global timeout reached`, naming the pod | Adjust the budget or scale the workload, then retry |

A budget-blocked eviction is the one case the reason cannot explain: the eviction API is retried until `npuPodDeletion.timeoutSeconds` elapses, and only the timeout reaches the annotation. The rejection that names the budget goes to the operator's standard error stream, not to the structured log.

Each clause names at most three pods and summarizes the rest as `and N more`. One clause and its remedy fit the 400-character limit on the skip-reason annotation; when several kinds block the same node at once the tail is still truncated, and the operator log holds the full list.

During `pod-restart-required`, a driver pod in `ImagePullBackOff`, `ErrImagePull`, `CrashLoopBackOff`, or a similar waiting state raises a `DriverUpgradePodStuck` Warning event immediately. The node is marked `upgrade-failed` only when `podRestartTimeoutSeconds` elapses or the pod restarts ten times, so a transient registry outage recovers on its own.

### Retry Paths

-   **Annotation.** Fix the cause first (the PodDisruptionBudget, the stuck job, the node), then request one new attempt. The operator removes the annotation when it re-admits the node. There is no automatic retry within the same driver revision.

    ```bash
    $ kubectl annotate node <NODE_NAME> rebellions.ai/npu-driver-upgrade-requested=true
    ```

-   **New driver revision.** Publishing a new driver image starts a new rollout, and every skipped or failed node is retried once.
-   **Self-heal.** A node that failed in `pod-restart-required` resumes on its own once a driver pod rendered from the DaemonSet's current template becomes Ready. Validation failures never self-heal.
-   **Pod template change.** A node that failed in `pod-restart-required` is also retried once when the driver DaemonSet's pod template changes without a new driver revision, which is how a bad `k8s-driver-manager` image is fixed: the stuck pod can never become Ready from its old spec, so correcting the image re-admits the nodes it broke. Nodes in `upgrade-done` are not touched by such a change.

To exclude a node from rollouts, label it `rebellions.ai/npu-driver-upgrade.skip=true`; the node parks in `upgrade-required` until the label is removed.

------------------------------------------------------------------------

## Monitoring

### Rollout Status

The `RBLNClusterPolicy` printcolumns summarize the rollout. Skipped nodes are never counted as done. `STATUS` reads `notReady` while nodes are mid-install; see [Policy Status While a Driver Installs](#policy-status-while-a-driver-installs).

```console
$ kubectl get rblnclusterpolicy
NAME             STATUS   ...   UPGRADE             UPGRADE-STATE
cluster-policy   notReady ...   12/40 (2 skipped)   Degraded
```

Both columns come from `status.driverUpgrade`, which the operator republishes on every reconcile:

```yaml
status:
  driverUpgrade:
    total: 40
    done: 12
    inProgress: 4
    pending: 21
    skipped: 2
    failed: 1
    state: Degraded
    progress: "12/40 (2 skipped)"
    lastTransitionTime: "2026-09-09T02:14:09Z"
```

| Field | Meaning |
|-------|---------|
| `total` | Nodes managed by the upgrade flow |
| `done` | Nodes in `upgrade-done` |
| `inProgress` | Nodes between `cordon-required` and `uncordon-required` |
| `pending` | Nodes in `upgrade-required`, plus nodes that have no state label yet |
| `skipped` | Nodes in `upgrade-skipped`. Never folded into `done` |
| `failed` | Nodes in `upgrade-failed` |
| `state` | Rollout-level disposition, derived from the counts as shown below |
| `progress` | `<done>/<total>`, with the skipped count appended when it is not zero |
| `lastTransitionTime` | Last time any count changed. Drives `UpgradeStalled` |

`state` is derived from the counts, first match wins:

| State | Condition | Meaning |
|:-----:|-----------|---------|
| `Degraded` | `failed > 0` | Failed nodes exist and each holds a parallelism slot |
| `InProgress` | `inProgress + pending > 0` | Nodes are moving or waiting for a slot |
| `PartiallyComplete` | `skipped > 0` | The rollout finished, but some nodes still run the old driver |
| `Complete` | otherwise | Every node runs the target driver |

### Conditions

| Type | True when | Reason | Message |
|------|-----------|--------|---------|
| `DriverUpgradeInProgress` | `inProgress + pending > 0` | `UpgradeInProgress`. When False: `NoUpgradeInProgress` | Node counts per disposition |
| `UpgradeDegraded` | `failed > 0`, immediately, even mid-rollout | `FailedNodes`. When False: `NoFailedNodes` | Failed nodes (up to five) with their recorded reasons, the parallelism cost, and both retry paths |
| `UpgradeIncomplete` | `skipped > 0` and `inProgress = pending = 0` | `NodesSkipped`. When False: `RolloutInProgress` while nodes are still moving, otherwise `NoSkippedNodes` | Skipped nodes (up to five) with their reasons and the retry command. With `RolloutInProgress` the message carries the running skipped count |
| `UpgradeStalled` | `inProgress > 0` and the counts have not changed for 30 minutes | `NoRecentTransition`. When False: `Progressing` | In-progress count and the time of the last transition |

`UpgradeIncomplete` waits for the rollout to settle because that is the moment a partial completion could pass for a finished one. `UpgradeStalled` requires in-flight nodes; a rollout blocked only by failed nodes holding every slot is reported by `UpgradeDegraded`, not by `UpgradeStalled`.

### Node State and Annotations

The state label is the query key, and `kubectl describe` shows the annotations that carry the reasons.

```bash
$ kubectl get nodes -L rebellions.ai/npu-driver-upgrade-state
$ kubectl get nodes -l rebellions.ai/npu-driver-upgrade-state=upgrade-failed
$ kubectl describe node <NODE_NAME>
```

All keys are prefixed `rebellions.ai/`. The operator writes the first four; `npu-driver-upgrade-requested` is the one you set.

| Annotation | Set | Cleared |
|------------|-----|---------|
| `npu-driver-upgrade-failure-reason` | On the transition to `upgrade-failed`: the failure message, truncated to 400 characters | When the node is retried or self-heals |
| `npu-driver-upgrade-failure-step` | On the transition to `upgrade-failed`: the state the node failed in | When the node is retried or self-heals |
| `npu-driver-upgrade-skip-reason` | On the transition to `upgrade-skipped`: the eviction error, truncated to 400 characters | When the node is retried, or when `autoUpgrade` is turned off |
| `npu-driver-upgrade-cordon` | `operator`, in the same patch as the cordon the rollout takes at `cordon-required`, or when the rollout adopts a cordon `k8s-driver-manager` left (`driver`, `vfio`, or the pre-rename `true`) | In the same patch as the uncordon: at the end of the rollout, when a skipped node returns to service, when `autoUpgrade` is turned off, or when the node leaves the driver's scope (`npu.deploy.driver` no longer `true`). A cordon carrying no claim is an administrator's and is never lifted |
| `npu-driver-upgrade-requested` | `true`, by you, to request one attempt for a done, skipped, or failed node | By the operator when it re-admits the node. Turning `autoUpgrade` off leaves it in place: a request that was not served is honored by the next rollout |

`k8s-driver-manager` writes the same `npu-driver-upgrade-cordon` key on the cordon it takes on its own eviction path with `autoUpgrade: false`, so each side can tell its cordon from an administrator's and from the other's. Under `autoUpgrade: true` the binary never lifts a cordon, so the operator adopts one it finds — at the cordon step when the node is admitted, or directly when the node's driver pod is already in sync (a manual-mode run parked on a blocked eviction, then the policy flipped) — and clears the binary's `npu-pod-eviction-blocked` mark with it. Builds of `k8s-driver-manager` before v0.3.0 tested the claim's presence only and would lift the operator's cordon; keep the pinned v0.3.0 or later. A node that lost its state label but still carries the operator's claim is released by the next `autoUpgrade: false` teardown, or immediately when it needs no upgrade.

### Events

Upgrade events are recorded on the node with a stable `reason`. Where a reason annotation exists, the event message carries it.

| Reason | Type | When |
|--------|:----:|------|
| `DriverUpgradeStarted` | Normal | `upgrade-required` → `cordon-required` |
| `DriverUpgradeSkipped` | Warning | Node moved to `upgrade-skipped`; the message carries the skip reason |
| `DriverUpgradeFailed` | Warning | Node moved to `upgrade-failed`; the message carries the failure reason |
| `DriverUpgradePodStuck` | Warning | Driver pod replacement is not progressing; repeats every reconcile while stuck |
| `DriverUpgradeCompleted` | Normal | Node moved from an in-progress state to `upgrade-done` |

```bash
$ kubectl get events -A \
  --field-selector involvedObject.kind=Node,involvedObject.name=<NODE_NAME> \
  --sort-by=.lastTimestamp
```

### Metrics

The gauge `rbln_operator_driver_upgrade_nodes{state=...}` reports the number of nodes per state label value; nodes without a label report as `unknown`. Every state is published on every reconcile, zeros included, so an alert on `rbln_operator_driver_upgrade_nodes{state="upgrade-skipped"} > 0` or `{state="upgrade-failed"} > 0` needs no special case for a missing series.

### Policy Status While a Driver Installs

Every run of the `k8s-driver-manager` init container switches the node's `rebellions.ai/npu.deploy.*` labels to `paused-for-driver-upgrade`, which removes the operator's component pods from the node, and switches them back when the init container ends, before the driver container loads the module. The driver pod runs it whenever its init containers run: when the pod is created, and again when it restarts after a node reboot. The pause happens with or without `autoUpgrade`, and also on runs that skip the reinstall.

While a node is paused its component DaemonSets no longer count it, so their own readiness would read as complete. The operator therefore holds the node's workload at `progressing`, and the policy at `notReady` with reason `WorkloadProgressing`, until no node of that workload is paused. Once the labels are back, the returning component pods wait for the driver before they become Ready, which keeps the policy `notReady` until the install finishes. The `Ready` condition names up to three paused nodes:

```console
$ kubectl get rblnclusterpolicy <POLICY_NAME> -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}'
Progressing workload(s): container(1 of 3 container node(s) paused for driver install/upgrade: node-a)
```

The `STATUS` column reads `notReady` for the length of every driver install, and for most of a rollout. `rbln_operator_reconcile_failed_total{controller="clusterpolicy"}` counts every reconcile that ends `notReady`, so it grows during these windows too. To alert on a policy that stays unready, use `rbln_operator_clusterpolicy_reconcile_status == 1` with a `for:` longer than a driver install takes on your nodes, not the rate of that counter.

A pause normally ends with its run. When a run is killed before it switches the labels back, the operator restores them itself once every `k8s-driver-manager` init container on the node has terminated. A node with no such container left, for example after the driver pod has been deleted, gives the operator nothing to judge the pause by: the labels stay paused and the policy stays `notReady`, naming the node, until you restore them.

```bash
$ kubectl get node <NODE_NAME> --show-labels | tr ',' '\n' | grep paused-for-driver-upgrade
$ kubectl label node <NODE_NAME> --overwrite <LABEL_KEY>=true
```

------------------------------------------------------------------------

## Upgrading the Operator from v0.5.x or Earlier

-   **Every driver pod's `DRIVER_CONFIG_DIGEST` changes once, from any earlier release.** The driver container's spec now carries the `/host/run/rbln` mount and the digest environment variable for the [driver state file](#driver-pod-restarts-without-a-driver-change), and the digest is a hash of that spec. With `autoUpgrade: true`, deploying this release starts one full rollout across every NPU node. With `autoUpgrade: false` nothing happens until a driver pod is next recreated, and that recreation reinstalls the driver as it does today.

Releases up to v0.5.0 accepted `upgradePolicy.drain` and `upgradePolicy.reboot`. Both blocks are gone: the operator evicts only the node's NPU pods and never reboots a node.

-   **Manifests.** Remove `drain` and `reboot` from any `RBLNClusterPolicy` manifest you apply directly; once the new CRD is installed, `kubectl apply` rejects them as unknown fields. If you relied on `drain.deleteEmptyDirData`, set `podDeletion.deleteEmptyDirData` instead. Helm-managed policies no longer render either block, and a `drain` block left in your values file fails the install with the same instruction (chart key: `npuPodDeletion.deleteEmptyDirData`); a leftover `reboot` block is ignored silently.
-   **Nodes mid-rollout.** Before upgrading the operator, finish or pause the rollout (`autoUpgrade: false`) so that no node is in `drain-required`, `reboot-required`, `reboot-validation-required` or `reboot-post-required`. Pausing does not lift the cordons those nodes hold, on the old operator or on the new one, which does not know the removed state names. Uncordon those nodes by hand, and delete any leftover `rbln-reboot-*` pod in the operator namespace before it reboots the node. A node left in one of the removed states past the upgrade is re-evaluated by the new operator and completes as `upgrade-done` (through the new flow when its driver pod is still the old revision, directly otherwise), but its cordon is not lifted and no event points at it.

    ```bash
    $ kubectl get nodes -l 'rebellions.ai/npu-driver-upgrade-state in (drain-required,reboot-required,reboot-validation-required,reboot-post-required)'
    $ kubectl uncordon <NODE_NAME>
    $ kubectl -n <OPERATOR_NAMESPACE> delete pod -l app.kubernetes.io/name=rbln-node-reboot
    ```

    The annotations `rebellions.ai/npu-driver-upgrade-pre-reboot-boot-id`, `-reboot-requested-at`, `-reboot-pod-name` and `-reboot-post-start-time` are left on such nodes and can be removed.
-   **Parked nodes are retried once.** This version identifies a driver revision by `DRIVER_CONFIG_DIGEST` instead of the DaemonSet controller revision. A node parked in `upgrade-skipped` or `upgrade-failed` by the old operator recorded the old identifier as its attempted revision, so on the first reconcile it reads as facing a new revision and is re-admitted once, exactly as it would be for a new driver image.
-   **Nodes in `pod-restart-required` restart their driver pod once more.** The new operator stamps every driver DaemonSet's pod template with `rebellions.ai/last-applied-template-hash` on its first pass. A driver pod the old operator already replaced carries no such stamp, so a node still in `pod-restart-required` reads its pod as outdated and recreates it one more time before completing. Nodes in `upgrade-done` are not affected.
