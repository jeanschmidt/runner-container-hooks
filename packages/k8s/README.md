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
- The `ACTIONS_RUNNER_POD_NAME` env should be set to the name of the pod
- The `ACTIONS_RUNNER_REQUIRE_JOB_CONTAINER` env should be set to true to prevent the runner from running any jobs outside of a container
- The runner pod should map a persistent volume claim into the `_work` directory
    - The `ACTIONS_RUNNER_CLAIM_NAME` env should be set to the persistent volume claim that contains the runner's working directory, otherwise it defaults to `${ACTIONS_RUNNER_POD_NAME}-work`
- Some actions runner env's are expected to be set. These are set automatically by the runner.
    - `RUNNER_WORKSPACE` is expected to be set to the workspace of the runner
    - `GITHUB_WORKSPACE` is expected to be set to the workspace of the job


## Relative composite actions (opt-in, no shared volume)

Set `ACTIONS_RUNNER_LOCAL_ACTIONS_ENABLED=true` on the **runner pod** before
`prepare_job`. Leave it unset for the original file-command transfer. Use a
fresh runner workspace and a job image that can run the runner's Node binary
under `/__e`. No extra Kubernetes permissions or workflow steps are needed.

After checkout at the workspace root, use `uses: ./.github/actions/example`.
This executes the checkout's version, not a trusted branch. Review job
permissions and credentials before switching a remote action to a PR checkout.

- After each script or JavaScript step, the hook returns only `action.yml` and
  `action.yaml` below `.github/actions` alongside the active file commands.
  It replaces the previous manifest set, including on a second checkout.
  Invalid or incomplete responses fail the step instead of using stale files.
- The runner resolves local composites. Before executing their steps, the hook
  sends newly completed remote dependencies from `_actions` to the job pod.
  No archive cache or runner changes are required.
- The hook reserves `.github/actions` in the **runner** workspace and refuses
  a pre-existing tree. Use regular files, up to 512 manifests, 256 KiB each,
  2 MiB combined, 16 directory levels and 1,024 characters per relative path.
  Directory names can contain ASCII letters, digits, dots, `_` and `-`.
  The 4 MiB encoded bundle limit applies only to manifests. File commands
  keep their normal tar transfer. Use ephemeral runners: the last mirror
  disappears with the runner pod, not in a separate cleanup hook.
- Local JavaScript and Docker actions, container-action steps, nested checkout
  roots and `hashFiles()` over checkout contents aren't supported in this mode.
  Restore remote references before disabling the flag on the runner pool.

## Limitations
- A [job containers](https://docs.github.com/en/actions/using-jobs/running-jobs-in-a-container) will be required for all jobs
- Building container actions from a dockerfile is not supported at this time
- Container actions will not have access to the services network or job container network
- Docker [create options](https://docs.github.com/en/actions/using-workflows/workflow-syntax-for-github-actions#jobsjob_idcontaineroptions) are not supported
- Container actions will have to specify the entrypoint, since the default entrypoint will be overridden to run the commands from the workflow.
- Container actions need to have the following binaries in their container image: `sh`, `env`, `tail`.
