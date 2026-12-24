# K8s Hooks

## Description
This implementation provides a way to dynamically spin up jobs to run container workflows, rather then relying on the default docker implementation. It is meant to be used when the runner itself is running in k8s, for example when using the [Actions Runner Controller](https://github.com/actions-runner-controller/actions-runner-controller)

## Pre-requisites 
Some things are expected to be set when using these hooks
- The runner itself should be running in a pod, with a service account with the following permissions
```
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  namespace: default
  name: runner-role
rules:
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list", "create", "delete"]
- apiGroups: [""]
  resources: ["pods/exec"]
  verbs: ["get", "create"]
- apiGroups: [""]
  resources: ["pods/log"]
  verbs: ["get", "list", "watch",]
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["get", "list", "create", "delete"]
```
- (Recommended) Granting `events` read access lets the hooks attach recent
  `Warning` events (e.g. `FailedScheduling`, `FailedMount`) to the error message
  when a pod fails to come online, and lets the image-pull grace check tell an
  in-flight retry from a plain backoff (see
  `ACTIONS_RUNNER_K8S_IMAGE_PULL_GRACE_SECONDS`). The hooks still work without
  it — they omit the event section from diagnostics and fall back to the plain
  grace window, which can abort a slow but progressing pull.
  `FailedScheduling` events are reported in diagnostics but never trigger a fast
  fail: the pod keeps queuing until the prepare-job timeout, because a single
  scheduler message often mixes normal node-affinity exclusions with real
  capacity shortages. `FailedMount` and `FailedBinding` events only trigger a
  fast fail after persisting past `ACTIONS_RUNNER_K8S_EVENT_GRACE_SECONDS`
  (default 300s), so a transient mount/binding failure that kubelet recovers on
  retry does not kill the job.
```
- apiGroups: [""]
  resources: ["events"]
  verbs: ["get", "list"]
```
- The `ACTIONS_RUNNER_POD_NAME` env should be set to the name of the pod
- The `ACTIONS_RUNNER_REQUIRE_JOB_CONTAINER` env should be set to true to prevent the runner from running any jobs outside of a container
- The runner pod should map a persistent volume claim into the `_work` directory
    - The `ACTIONS_RUNNER_CLAIM_NAME` env should be set to the persistent volume claim that contains the runner's working directory, otherwise it defaults to `${ACTIONS_RUNNER_POD_NAME}-work`
- Some actions runner env's are expected to be set. These are set automatically by the runner.
    - `RUNNER_WORKSPACE` is expected to be set to the workspace of the runner
    - `GITHUB_WORKSPACE` is expected to be set to the workspace of the job
- Optional tuning env's
    - Error classification and wait times are defined in one config file:
      `packages/k8s/src/k8s/error-policy.ts` (`ERROR_POLICY`). Each waiting,
      terminated, or event reason picks `action: 'fail' | 'wait' | 'ignore'`;
      `wait` entries require `graceSeconds` and fail only after that window. The
      env vars below can still override these defaults at runtime.
    - `ACTIONS_RUNNER_K8S_UNRECOVERABLE_WAITING_REASONS` — comma-separated list of
      extra container `waiting` reasons that should be treated as deterministic
      terminal failures (fail fast instead of waiting for the timeout). These are
      *added* to the built-ins (`InvalidImageName`, `CreateContainerConfigError`);
      the built-ins can never be removed. Use with care — only list reasons that
      are truly unrecoverable for your workloads (e.g. `CrashLoopBackOff`).
    - `ACTIONS_RUNNER_K8S_IMAGE_PULL_GRACE_SECONDS` — how long `ImagePullBackOff`
      / `ErrImagePull` may persist before the hook fails the job (default `300`,
      i.e. 5 minutes). Only affects image-pull waiting reasons, not other `wait`
      entries. The pod is given this window to self-heal, e.g. during a
      transient network outage. When the grace period expires the hook checks
      the pod's events: if the latest `Pulling` event is newer than the latest
      pull failure (`FailedPullImage` / `BackOffPullImage`, or
      `Failed` / `BackOff` / `InspectFailed` depending on the kubelet build), a
      retry is still in flight and the window restarts, so a large image that
      keeps making progress is not killed mid-transfer (the overall
      prepare-job timeout still applies). This check needs the recommended
      `events` list permission; without it the plain grace window is used and a
      slow retry is killed at the grace boundary. Permanent image errors (bad
      tag, invalid credentials, missing repository) are detected from the
      waiting message and still fail immediately. Set to `0` to fail as soon as
      the pull failure is observed (the previous behavior).
    - `ACTIONS_RUNNER_K8S_EVENT_GRACE_SECONDS` — how long an event reason
      configured as `wait` (default: `FailedMount`, `FailedBinding`) may persist
      before the hook fails the job (default from `ERROR_POLICY`, `300`, i.e.
      5 minutes). Persistence follows the event's own first/last timestamps, so
      a stale event left behind after recovery does not trigger a fail. Set to
      `0` to fail on the first matching event.
    - `ACTIONS_RUNNER_K8S_LOG_PLACEMENT` — print a framed block to the job log
      (inside the `Initialize containers` step) describing where the job is
      being set up:
      ```
      ┌─ runner-container-hooks ─────────────────────────────────────────────────┐
        scale set    linux-aarch64-a3-800i-feds-2
        runner pod   linux-aarch64-a3-800i-feds-2-runner-2fgtx
        runner node  xxx.xxx.xxx.155
        job pod      linux-aarch64-a3-800i-feds-2-runner-2fgtx-workflow
        job node     xxx.xxx.xxx.53  (+92s to Running)
        npu          huawei.com/ascend-1980 x2
        resources    cpu 8/8 mem 64Gi/64Gi  qos=Guaranteed
        karmada      cluster=aiframework  policy=runner-pods  reservation=a3-n.2
      └──────────────────────────────────────────────────────────────────────────┘
      ```
      The rules are two columns wider than the longest row, mirroring the
      two-space inset on the left. The `scale set`, `runner node`, `job node`
      and the `cluster=` part of the `karmada` row are rendered in bold with
      ANSI SGR sequences (they are zero-width, applied after the widths are
      computed, so the frame stays aligned; viewers that strip ANSI just show
      plain text).
      The runner pod (where `Set up job` ran) and the job pod (where the
      workflow steps run) are usually on different nodes, and for federated
      scale sets even in different clusters, so a failing job otherwise gives no
      clue about where it was supposed to run. The block is printed on both the
      success and the failure path. Plain `run:` steps execute inside the job
      pod and create no pod of their own; step-level container actions
      (`uses: docker://...`) do create a fresh pod per step, so each of those
      logs a single `[placement] step pod=... node=...` line. The `karmada` row
      is derived from the annotations
      Karmada stamps onto the member-cluster pod (`work.karmada.io/namespace`
      carries the execution cluster); the full arc-fedsched decision record
      (queue time, grant node/units) lives on the `ResourceBinding` in the
      Karmada control plane and is not reachable from the job.
      Node names are masked to their last octet (`192.168.0.53` →
      `xxx.xxx.xxx.53`) because on these clusters the node name is the node IP
      and some repositories using these runners are public; the last octet still
      identifies the node within a cluster. Non-IPv4 node names are printed
      unchanged. This needs no extra RBAC — it only reads pods in the runner's
      own namespace. Default `true`; set to `false` to omit the block entirely.


## Limitations
- A [job containers](https://docs.github.com/en/actions/using-jobs/running-jobs-in-a-container) will be required for all jobs
- Building container actions from a dockerfile is not supported at this time
- Container actions will not have access to the services network or job container network
- Docker [create options](https://docs.github.com/en/actions/using-workflows/workflow-syntax-for-github-actions#jobsjob_idcontaineroptions) are not supported
- Container actions will have to specify the entrypoint, since the default entrypoint will be overridden to run the commands from the workflow.
- Container actions need to have the following binaries in their container image: `sh`, `env`, `tail`.
