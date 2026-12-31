import * as core from '@actions/core'
import * as fs from 'fs'
import * as path from 'path'
import * as net from 'net'
import { spawn } from 'child_process'
import * as k8s from '@kubernetes/client-node'
import tar from 'tar-fs'
import * as stream from 'stream'
import { WritableStreamBuffer } from 'stream-buffers'
import { createHash, randomBytes, timingSafeEqual } from 'crypto'
import type { ContainerInfo, Registry } from 'hooklib'
import {
  getRunnerPodName,
  getSecretName,
  JOB_CONTAINER_NAME,
  RunnerInstanceLabel
} from '../hooks/constants'
import {
  PodPhase,
  mergePodSpecWithOptions,
  mergeObjectMeta,
  fixArgs,
  listDirAllCommand,
  listFilesStatCommand,
  sleep,
  retryK8sApiCall,
  isK8sApiNotFoundError,
  isK8sApiAlreadyExistsError,
  isExecDialError,
  RetryK8sApiCallOptions,
  EXTERNALS_VOLUME_NAME,
  GITHUB_VOLUME_NAME,
  WORK_VOLUME
} from './utils'
import * as shlex from 'shlex'
import { ERROR_POLICY, FailureRule } from './error-policy'
import {
  completeFileSync,
  FileSyncFailureDetails,
  recordFileSyncAttempt,
  summarizePodStatus,
  trackK8sApi
} from '../metrics'

export { ERROR_POLICY } from './error-policy'

const kc = new k8s.KubeConfig()

kc.loadFromDefault()

// trackK8sApi counts every call (operation, result, duration) transparently.
const k8sApi = trackK8sApi(kc.makeApiClient(k8s.CoreV1Api))
const k8sBatchV1Api = trackK8sApi(kc.makeApiClient(k8s.BatchV1Api))
const k8sAuthorizationV1Api = trackK8sApi(
  kc.makeApiClient(k8s.AuthorizationV1Api)
)

const DEFAULT_WAIT_FOR_POD_TIME_SECONDS = ERROR_POLICY.prepareJobTimeoutSeconds

// The node-side blackhole observed on the HK CI nodes lasts up to ~127s (the
// kernel SYN retry budget), which is longer than the default 4-attempt policy
// (~81s) can ride through. Both cleanup and create use this budget: they run on
// the same ClusterIP path and both must survive the same window.
const BLACKHOLE_RETRY_OPTIONS: RetryK8sApiCallOptions = { attempts: 6 }

/**
 * Creates a pod, treating AlreadyExists as success. A create that timed out
 * client-side may already have been applied by the server, so the retry
 * legitimately observes 409; reading the object back keeps the call idempotent.
 */
async function createPodIdempotently(
  api: k8s.CoreV1Api,
  body: k8s.V1Pod,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<k8s.V1Pod> {
  const name = body.metadata?.name
  try {
    return await retryK8sApiCall(
      async () => api.createNamespacedPod({ namespace: namespace(), body }),
      `createNamespacedPod(${name})`,
      retryOptions
    )
  } catch (err) {
    if (!name || !isK8sApiAlreadyExistsError(err)) {
      throw err
    }
    // The link may still be blackholed, so the read-back needs the same
    // timeout and retry policy as the create itself.
    return await retryK8sApiCall(
      async () => api.readNamespacedPod({ name, namespace: namespace() }),
      `readNamespacedPod(${name})`,
      retryOptions
    )
  }
}

/**
 * Secret counterpart of createPodIdempotently.
 */
async function createSecretIdempotently(
  api: k8s.CoreV1Api,
  body: k8s.V1Secret,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<k8s.V1Secret> {
  const name = body.metadata?.name
  try {
    return await retryK8sApiCall(
      async () => api.createNamespacedSecret({ namespace: namespace(), body }),
      `createNamespacedSecret(${name})`,
      retryOptions
    )
  } catch (err) {
    if (!name || !isK8sApiAlreadyExistsError(err)) {
      throw err
    }
    // Same as the pod path: the read-back must not fall back to an untimed call.
    return await retryK8sApiCall(
      async () => api.readNamespacedSecret({ name, namespace: namespace() }),
      `readNamespacedSecret(${name})`,
      retryOptions
    )
  }
}

// Exec reaches the container through the apiserver → kubelet:10250 proxy rather
// than the regular API path, and a step can legitimately run for minutes, so the
// per-request timeout is disabled (timeoutMs: 0) and the exec transport keeps its
// own 30s dial budget. Exec and the cleanup/create paths must ride through the
// same ~127s node-side blackhole, hence the same attempt budget. The retry
// predicate is narrowed to isExecDialError: only failures that happen while
// dialing kubelet are retried, because at that point the command never started.
const EXEC_RETRY_OPTIONS: RetryK8sApiCallOptions = {
  attempts: 5,
  baseDelayMs: 1000,
  maxDelayMs: 5000,
  timeoutMs: 0,
  isRetryable: isExecDialError
}

export const requiredPermissions = [
  {
    group: '',
    verbs: ['get', 'list', 'create', 'delete'],
    resource: 'pods',
    subresource: ''
  },
  {
    group: '',
    verbs: ['get', 'create'],
    resource: 'pods',
    subresource: 'exec'
  },
  {
    group: '',
    verbs: ['get', 'list', 'watch'],
    resource: 'pods',
    subresource: 'log'
  },
  {
    group: '',
    verbs: ['create', 'delete', 'get', 'list'],
    resource: 'secrets',
    subresource: ''
  }
]

export async function createJobPod(
  name: string,
  jobContainer?: k8s.V1Container,
  services?: k8s.V1Container[],
  registry?: Registry,
  extension?: k8s.V1PodTemplateSpec,
  api: k8s.CoreV1Api = k8sApi,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<k8s.V1Pod> {
  const containers: k8s.V1Container[] = []
  if (jobContainer) {
    containers.push(jobContainer)
  }
  if (services?.length) {
    containers.push(...services)
  }

  const appPod = new k8s.V1Pod()

  appPod.apiVersion = 'v1'
  appPod.kind = 'Pod'

  appPod.metadata = new k8s.V1ObjectMeta()
  appPod.metadata.name = name

  const instanceLabel = new RunnerInstanceLabel()
  appPod.metadata.labels = {
    [instanceLabel.key]: instanceLabel.value
  }
  appPod.metadata.annotations = {}

  appPod.spec = new k8s.V1PodSpec()
  appPod.spec.containers = containers
  appPod.spec.securityContext = {
    fsGroup: 1001
  }

  // Extract working directory from GITHUB_WORKSPACE
  // GITHUB_WORKSPACE is like /__w/repo-name/repo-name
  const githubWorkspace = process.env.GITHUB_WORKSPACE
  const workingDirPath = githubWorkspace?.split('/').slice(-2).join('/') ?? ''

  const initCommands = [
    'mkdir -p /mnt/externals',
    'mkdir -p /mnt/work',
    'mkdir -p /mnt/github',
    'mv /home/runner/externals/* /mnt/externals/'
  ]

  if (workingDirPath) {
    initCommands.push(`mkdir -p /mnt/work/${workingDirPath}`)
  }

  appPod.spec.initContainers = [
    {
      name: 'fs-init',
      image:
        process.env.ACTIONS_RUNNER_IMAGE ||
        'ghcr.io/actions/actions-runner:latest',
      command: ['sh', '-c', initCommands.join(' && ')],
      securityContext: {
        runAsGroup: 1001,
        runAsUser: 1001
      },
      volumeMounts: [
        {
          name: EXTERNALS_VOLUME_NAME,
          mountPath: '/mnt/externals'
        },
        {
          name: WORK_VOLUME,
          mountPath: '/mnt/work'
        },
        {
          name: GITHUB_VOLUME_NAME,
          mountPath: '/mnt/github'
        }
      ]
    }
  ]

  appPod.spec.restartPolicy = 'Never'

  appPod.spec.volumes = [
    {
      name: EXTERNALS_VOLUME_NAME,
      emptyDir: {}
    },
    {
      name: GITHUB_VOLUME_NAME,
      emptyDir: {}
    },
    {
      name: WORK_VOLUME,
      emptyDir: {}
    }
  ]

  if (registry) {
    const secret = await createDockerSecret(registry, api, retryOptions)
    if (!secret?.metadata?.name) {
      throw new Error(`created secret does not have secret.metadata.name`)
    }
    const secretReference = new k8s.V1LocalObjectReference()
    secretReference.name = secret.metadata.name
    appPod.spec.imagePullSecrets = [secretReference]
  }

  if (extension?.metadata) {
    mergeObjectMeta(appPod, extension.metadata)
  }

  if (extension?.spec) {
    mergePodSpecWithOptions(appPod.spec, extension.spec)
  }

  return await createPodIdempotently(api, appPod, retryOptions)
}

export async function createContainerStepPod(
  name: string,
  container: k8s.V1Container,
  extension?: k8s.V1PodTemplateSpec,
  api: k8s.CoreV1Api = k8sApi,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<k8s.V1Pod> {
  const appPod = new k8s.V1Pod()

  appPod.apiVersion = 'v1'
  appPod.kind = 'Pod'

  appPod.metadata = new k8s.V1ObjectMeta()
  appPod.metadata.name = name

  const instanceLabel = new RunnerInstanceLabel()
  appPod.metadata.labels = {
    [instanceLabel.key]: instanceLabel.value
  }
  appPod.metadata.annotations = {}

  appPod.spec = new k8s.V1PodSpec()
  appPod.spec.containers = [container]

  appPod.spec.restartPolicy = 'Never'

  appPod.spec.volumes = [
    {
      name: EXTERNALS_VOLUME_NAME,
      emptyDir: {}
    },
    {
      name: GITHUB_VOLUME_NAME,
      emptyDir: {}
    },
    {
      name: WORK_VOLUME,
      emptyDir: {}
    }
  ]

  if (extension?.metadata) {
    mergeObjectMeta(appPod, extension.metadata)
  }

  if (extension?.spec) {
    mergePodSpecWithOptions(appPod.spec, extension.spec)
  }

  return await createPodIdempotently(api, appPod, retryOptions)
}

export async function deletePod(name: string): Promise<void> {
  await k8sApi.deleteNamespacedPod({
    name,
    namespace: namespace(),
    gracePeriodSeconds: 0
  })
}

export async function execPodStep(
  command: string[],
  podName: string,
  containerName: string,
  stdin?: stream.Readable,
  retryOptions: RetryK8sApiCallOptions = EXEC_RETRY_OPTIONS
): Promise<number> {
  const args = fixArgs(command)
  return await retryK8sApiCall(
    async () => {
      const exec = new k8s.Exec(kc)
      return await new Promise<number>(function (resolve, reject) {
        exec
          .exec(
            namespace(),
            podName,
            containerName,
            args,
            process.stdout,
            process.stderr,
            stdin ?? null,
            false /* tty */,
            resp => {
              core.debug(`execPodStep response: ${JSON.stringify(resp)}`)
              if (resp.status === 'Success') {
                resolve(resp.code || 0)
              } else {
                core.debug(
                  JSON.stringify({
                    message: resp?.message,
                    details: resp?.details
                  })
                )
                reject(new Error(resp?.message || 'execPodStep failed'))
              }
            }
          )
          .catch(e => reject(e))
      })
    },
    `execPodStep(${podName}/${containerName})`,
    retryOptions
  )
}

// Variant of execPodStep that also captures the last `tailLines` lines of
// combined stdout/stderr so callers can surface the script's own output on
// failure. Returns the exit code plus the tail (empty string on success or if
// nothing was emitted). The original streams are still tee'd to
// process.stdout/process.stderr so GitHub Actions logs are unchanged.
export async function execPodStepWithOutput(
  command: string[],
  podName: string,
  containerName: string,
  tailLines = 20,
  stdin?: stream.Readable,
  retryOptions: RetryK8sApiCallOptions = EXEC_RETRY_OPTIONS
): Promise<{ code: number; output: string }> {
  const args = fixArgs(command)
  return await retryK8sApiCall(
    async () =>
      await runExecPodStepWithOutput(
        args,
        podName,
        containerName,
        tailLines,
        stdin
      ),
    `execPodStepWithOutput(${podName}/${containerName})`,
    retryOptions
  )
}

async function runExecPodStepWithOutput(
  command: string[],
  podName: string,
  containerName: string,
  tailLines: number,
  stdin?: stream.Readable
): Promise<{ code: number; output: string }> {
  const exec = new k8s.Exec(kc)

  // Ring buffer of the last N non-empty lines (cap to keep memory bounded).
  const buffer: string[] = []
  const push = (line: string): void => {
    if (line.length === 0) return
    buffer.push(line)
    if (buffer.length > tailLines) buffer.shift()
  }

  // Separate pending buffers per stream to prevent stdout/stderr interleaving.
  let pendingOut = ''
  const ingestOut = (chunk: Buffer | string): void => {
    pendingOut += chunk.toString('utf8')
    const lines = pendingOut.split(/\r?\n/)
    pendingOut = lines.pop() ?? ''
    for (const line of lines) push(line)
  }

  let pendingErr = ''
  const ingestErr = (chunk: Buffer | string): void => {
    pendingErr += chunk.toString('utf8')
    const lines = pendingErr.split(/\r?\n/)
    pendingErr = lines.pop() ?? ''
    for (const line of lines) push(line)
  }

  const flushPending = (): void => {
    if (pendingOut) {
      push(pendingOut)
      pendingOut = ''
    }
    if (pendingErr) {
      push(pendingErr)
      pendingErr = ''
    }
  }

  const capture = new stream.Writable({
    write(chunk: Buffer | string, _enc, cb) {
      try {
        ingestOut(chunk)
        process.stdout.write(chunk)
        cb()
      } catch (e) {
        cb(e as Error)
      }
    }
  })
  const captureErr = new stream.Writable({
    write(chunk: Buffer | string, _enc, cb) {
      try {
        ingestErr(chunk)
        process.stderr.write(chunk)
        cb()
      } catch (e) {
        cb(e as Error)
      }
    }
  })

  // Parse an exit code from a k8s exec error/status message.
  // Handles both "command terminated with exit code N" and
  // "command terminated with non-zero exit code: command terminated with exit code N".
  const parseExitCode = (msg: string | undefined): number | null => {
    const m = msg?.match(/exit code[:\s]+(\d+)/i)
    return m ? parseInt(m[1], 10) : null
  }

  return await new Promise(function (resolve, reject) {
    exec
      .exec(
        namespace(),
        podName,
        containerName,
        command,
        capture,
        captureErr,
        stdin ?? null,
        false /* tty */,
        resp => {
          core.debug(`execPodStepWithOutput response: ${JSON.stringify(resp)}`)
          flushPending()
          if (resp.status === 'Success') {
            resolve({ code: resp.code || 0, output: buffer.join('\n') })
          } else {
            // k8s exec returns status='Failure' for non-zero script exit.
            // resp.code may be undefined depending on k8s version; fall back
            // to parsing the exit code from the message string.
            const code = parseExitCode(resp?.message)
            if (code !== null) {
              resolve({ code, output: buffer.join('\n') })
            } else {
              reject(new Error(resp?.message || 'execPodStepWithOutput failed'))
            }
          }
        }
      )
      .catch(e => {
        // In @kubernetes/client-node v1.x the promise returned by exec()
        // itself rejects for non-zero exits (the status callback may or may
        // not fire first). Detect this case via the error message so the
        // caller can classify the error instead of treating it as a hook
        // failure. Genuine failures (connection drop, etc.) still reject.
        flushPending()
        const errMsg = e instanceof Error ? e.message : String(e)
        const code = parseExitCode(errMsg)
        if (code !== null) {
          resolve({ code, output: buffer.join('\n') })
        } else {
          reject(e)
        }
      })
  })
}

export async function execCalculateOutputHashSorted(
  podName: string,
  containerName: string,
  command: string[],
  retryOptions: RetryK8sApiCallOptions = EXEC_RETRY_OPTIONS
): Promise<{ hash: string; lines: string[] }> {
  return await retryK8sApiCall(
    async () =>
      await runExecCalculateOutputHashSorted(podName, containerName, command),
    `execCalculateOutputHashSorted(${podName}/${containerName})`,
    retryOptions
  )
}

async function runExecCalculateOutputHashSorted(
  podName: string,
  containerName: string,
  command: string[]
): Promise<{ hash: string; lines: string[] }> {
  const exec = new k8s.Exec(kc)

  let output = ''
  const outputWriter = new stream.Writable({
    write(chunk, _enc, cb) {
      try {
        output += chunk.toString('utf8')
        cb()
      } catch (e) {
        cb(e as Error)
      }
    }
  })

  await new Promise<void>((resolve, reject) => {
    exec
      .exec(
        namespace(),
        podName,
        containerName,
        command,
        outputWriter, // capture stdout
        process.stderr,
        null,
        false /* tty */,
        resp => {
          core.debug(`internalExecOutput response: ${JSON.stringify(resp)}`)
          if (resp.status === 'Success') {
            resolve()
          } else {
            core.debug(
              JSON.stringify({
                message: resp?.message,
                details: resp?.details
              })
            )
            reject(new Error(resp?.message || 'internalExecOutput failed'))
          }
        }
      )
      .catch(e => reject(e))
  })

  outputWriter.end()

  // Sort lines for consistent ordering across platforms
  const lines = output
    .split('\n')
    .filter(line => line.length > 0)
    .sort()
  const sortedOutput = lines.join('\n') + '\n'

  const hash = createHash('sha256')
  hash.update(sortedOutput)
  return { hash: hash.digest('hex'), lines }
}

export async function localCalculateOutputHashSorted(
  commands: string[]
): Promise<{ hash: string; lines: string[] }> {
  return await new Promise<{ hash: string; lines: string[] }>(
    (resolve, reject) => {
      const child = spawn(commands[0], commands.slice(1), {
        stdio: ['ignore', 'pipe', 'ignore']
      })

      let output = ''
      child.stdout.on('data', chunk => {
        output += chunk.toString('utf8')
      })
      child.on('error', reject)
      child.on('close', (code: number) => {
        if (code === 0) {
          // Sort lines for consistent ordering across distributions/platforms
          const lines = output
            .split('\n')
            .filter(line => line.length > 0)
            .sort()
          const sortedOutput = lines.join('\n') + '\n'

          const hash = createHash('sha256')
          hash.update(sortedOutput)
          resolve({ hash: hash.digest('hex'), lines })
        } else {
          reject(new Error(`child process exited with code ${code}`))
        }
      })
    }
  )
}

// Patterns in pod-side tar stderr that mark a REAL extraction failure —
// bad archive data, IO errors, unrecognized options — as opposed to the
// metadata-only failures tolerated below. Compared case-insensitively:
// GNU tar and busybox tar capitalize their messages differently, and a
// corrupt archive shows up as either "unexpected EOF" or "does not look
// like a tar archive" depending on where the damage is.
const TAR_FATAL_STDERR_PATTERN =
  'Cannot read|unexpected|unrecognized|No such|short read|Cannot open|EOF|does not look like a tar archive'

// Builds the pod-side `sh -c` script that extracts the archive arriving on
// stdin into `containerPath` and fixes up permissions. Shared by the exec
// fallback and the direct to-pod script so the stderr classification and
// the chmod/sync steps cannot drift apart.
//
// Failure handling: a failed tar must not be masked by the trailing
// `sync || true`. But the failure is only fatal when the DATA is bad: on
// real clusters the job container extracts into the /__w mount point as a
// non-root user and tar exits non-zero AFTER a complete extraction because
// it cannot restore the mount point's own metadata (utime/chmod EPERM).
// The stderr blocklist treats IO/data/option errors as fatal — surfacing
// tar's stderr through the exec channel before exiting — while tolerating
// the metadata-only failures; the listing verification still proves the
// content. Only --no-same-owner is assumed because the job image may ship
// busybox tar.
//
// The stderr goes to /tmp/.hooks-tar.err so fatal vs tolerated can be told
// apart. A job container with readOnlyRootFilesystem has no writable /tmp:
// that redirection would fail before tar even runs and break workflows
// that worked with plain 2>/dev/null, so the script probes writability
// first and falls back to discarding stderr entirely — all non-zero exits
// are then tolerated and the listing verification throw is the safety net.
// `stdinRedirect` is '' when the archive arrives on the exec stdin pipe or
// '<&3' on the direct channel.
//
// If `cleanDestination` is true, the destination directory contents are
// removed before extraction so the destination is an exact mirror of the
// archive. Extracting over an existing directory leaves stale files behind
// (tar only overwrites entries present in the archive); a single pod-side
// extra file then makes every later listing verification fail forever.
export function podExtractScript(
  containerPath: string,
  stdinRedirect: string,
  cleanDestination = false
): string {
  const errFile = '/tmp/.hooks-tar.err'
  const quotedPath = shlex.quote(containerPath)
  const stdinPart = stdinRedirect ? ` ${stdinRedirect}` : ''
  const tarCommand = `tar xf - --no-same-owner -C ${quotedPath}${stdinPart}`
  const cleanCommand = cleanDestination
    ? `if [ -d ${quotedPath} ]; then rm -rf -- ${quotedPath}/* ${quotedPath}/.[!.]* ${quotedPath}/..?* 2>/dev/null || true; fi\n`
    : ''
  // Some minimal job images (e.g. openEuler 24.03) have no `find`; without
  // a fallback the permission fixup would fail silently under 2>/dev/null.
  const fixup =
    `if command -v find >/dev/null 2>&1; then ` +
    `find ${quotedPath} -type f -exec chmod u+rw {} \\; 2>/dev/null; ` +
    `find ${quotedPath} -type d -exec chmod u+rwx {} \\; 2>/dev/null; ` +
    `else chmod -R u+rwX ${quotedPath} 2>/dev/null; fi; ` +
    `sync 2>/dev/null || true`
  return (
    cleanCommand +
    // A subshell probe: a read-only rootfs fails the redirection inside
    // the subshell only, and the outer script keeps running.
    `if (true 2>${errFile}) 2>/dev/null; then\n` +
    `${tarCommand} 2>${errFile} || { ` +
    `if grep -qEi '${TAR_FATAL_STDERR_PATTERN}' ${errFile} 2>/dev/null; then ` +
    // Surface tar's stderr with the failure before removing the file:
    // a bare exit code is not enough to debug a broken transfer.
    `echo 'tar extraction failed:' >&2; cat ${errFile} >&2; rm -f ${errFile}; exit 1; fi; rm -f ${errFile}; }\n` +
    `else\n` +
    `${tarCommand} 2>/dev/null || true\n` +
    `fi\n` +
    fixup
  )
}

const CP_TO_POD_TRANSFER_ATTEMPTS = 30
const CP_TO_POD_SYNC_ROUNDS = 3
const CP_TO_POD_VERIFICATION_ATTEMPTS = 3
const CP_TO_POD_VERIFICATION_DELAY_MS = 1000

export interface ExecCpToPodOptions {
  // Remove the destination directory contents before extracting. Callers
  // that sync a directory repeatedly into the same pod (e.g. /__w/_temp)
  // should enable this so stale pod-side files cannot survive extraction
  // and poison every later listing verification.
  cleanDestination?: boolean
}

async function transferRunnerTreeToPod(
  podName: string,
  runnerPath: string,
  containerPath: string,
  cleanDestination: boolean
): Promise<void> {
  let attempt = 0
  while (true) {
    recordFileSyncAttempt('runner_to_pod')
    try {
      let directSucceeded = false
      if (
        syncModeIsDirect() &&
        directSyncToPodConsecutiveFailures < directSyncMaxFailures()
      ) {
        try {
          await transferTarToPodDirectOnce(
            podName,
            runnerPath,
            containerPath,
            envPositiveInt(
              'HOOKS_SYNC_DIRECT_TIMEOUT_MS',
              CP_TO_POD_DIRECT_TIMEOUT_MS
            ),
            cleanDestination
          )
          directSucceeded = true
        } catch (directError) {
          directSyncToPodConsecutiveFailures++
          core.warning(
            `[cpToPod] direct pod-to-pod transfer failed (${errorText(directError)}); falling back to the exec channel`
          )
        }
      }

      if (!directSucceeded) {
        const exec = new k8s.Exec(kc)
        // Use tar to extract with --no-same-owner to avoid ownership issues.
        // Then use find to fix permissions. The extraction script is shared
        // with the direct to-pod path (podExtractScript) so the tar failure
        // classification — fatal data/IO errors vs tolerated mount-point
        // metadata failures — and the read-only-rootfs fallback stay in sync.
        const command = [
          'sh',
          '-c',
          podExtractScript(containerPath, '', cleanDestination)
        ]
        const readStream = tar.pack(runnerPath)
        const errStream = new WritableStreamBuffer()
        await new Promise((resolve, reject) => {
          exec
            .exec(
              namespace(),
              podName,
              JOB_CONTAINER_NAME,
              command,
              null,
              errStream,
              readStream,
              false,
              async status => {
                if (errStream.size()) {
                  reject(
                    new Error(
                      `Error from execCpToPod - status: ${status.status}, details: \n ${errStream.getContentsAsString()}`
                    )
                  )
                } else if (status.status !== 'Success') {
                  // A non-zero pod-side exit (tar extraction failed) used to
                  // resolve here unnoticed, leaving a torn or empty target
                  // behind while the caller reported success. Reject so the
                  // retry loop re-transfers.
                  reject(
                    new Error(
                      `execCpToPod: pod-side extraction exited with status '${status.status}'`
                    )
                  )
                } else {
                  resolve(status)
                }
              }
            )
            .catch(e => reject(e))
        })
      }

      // Only a successful *direct* transfer clears the failure streak; a
      // successful exec fallback means the direct channel is still unhealthy.
      if (directSucceeded) {
        directSyncToPodConsecutiveFailures = 0
      }
      return
    } catch (error) {
      core.debug(`cpToPod: Attempt ${attempt + 1} failed: ${error}`)
      attempt++
      if (attempt >= CP_TO_POD_TRANSFER_ATTEMPTS) {
        throw new Error(
          `cpToPod failed after ${attempt} attempts: ${JSON.stringify(error)}`
        )
      }
      await sleep(1000)
    }
  }
}

export async function execCpToPod(
  podName: string,
  runnerPath: string,
  containerPath: string,
  options: ExecCpToPodOptions = {}
): Promise<void> {
  const startedAt = Date.now()
  let syncError: unknown = undefined
  try {
    await execCpToPodImpl(podName, runnerPath, containerPath, options)
  } catch (error) {
    syncError = error
    throw error
  } finally {
    await completeFileSync(
      'runner_to_pod',
      Date.now() - startedAt,
      syncError,
      syncError === undefined
        ? undefined
        : await fileSyncFailureDetails(podName, containerPath)
    )
  }
}

/** Context for the file_sync_failure event: pod identity + best-effort status. */
async function fileSyncFailureDetails(
  podName: string,
  containerPath: string
): Promise<FileSyncFailureDetails> {
  const details: FileSyncFailureDetails = {
    job_pod: podName,
    path: containerPath
  }
  try {
    Object.assign(details, summarizePodStatus(await getPodByName(podName)))
  } catch {
    // best effort: the pod may already be gone
  }
  return details
}

async function execCpToPodImpl(
  podName: string,
  runnerPath: string,
  containerPath: string,
  options: ExecCpToPodOptions = {}
): Promise<void> {
  core.debug(`Copying ${runnerPath} to pod ${podName} at ${containerPath}`)
  const cleanDestination = options.cleanDestination === true

  let verified = false
  let lastSummary = ''
  for (let round = 1; round <= CP_TO_POD_SYNC_ROUNDS; round++) {
    await transferRunnerTreeToPod(
      podName,
      runnerPath,
      containerPath,
      cleanDestination
    )

    let roundVerified = false
    for (let i = 0; i < CP_TO_POD_VERIFICATION_ATTEMPTS; i++) {
      try {
        const { hash: want, lines: wantLines } =
          await localCalculateOutputHashSorted([
            'sh',
            '-c',
            listDirAllCommand(runnerPath)
          ])

        const { hash: got, lines: gotLines } =
          await execCalculateOutputHashSorted(podName, JOB_CONTAINER_NAME, [
            'sh',
            '-c',
            listDirAllCommand(containerPath)
          ])

        if (got !== want) {
          const diff = analyzeListingMismatch(
            wantLines,
            gotLines,
            'runner',
            'pod'
          )
          lastSummary = diff.summary
          core.debug(
            `[cpToPod hash mismatch attempt ${i + 1}/${CP_TO_POD_VERIFICATION_ATTEMPTS}] round=${round}/${CP_TO_POD_SYNC_ROUNDS} want='${want}' got='${got}'`
          )
          core.debug(
            `[cpToPod] runner file count=${wantLines.length} pod file count=${gotLines.length}`
          )
          core.debug(
            `[cpToPod] only in runner: ${JSON.stringify(diff.onlyInWant)}`
          )
          core.debug(
            `[cpToPod] only in pod:    ${JSON.stringify(diff.onlyInGot)}`
          )
          core.debug(
            `[cpToPod] size mismatch:  ${JSON.stringify(diff.sizeDiff)}`
          )
          // The runner snapshot is fixed, so re-listing the same pod copy
          // cannot converge. Retry with a fresh transfer instead.
          break
        }
        roundVerified = true
        verified = true
        break
      } catch (error) {
        lastSummary = `pod-side listing failed: ${errorText(error)}`
        core.debug(
          `[cpToPod] verification attempt ${i + 1}/${CP_TO_POD_VERIFICATION_ATTEMPTS} failed: ${errorText(error)}`
        )
        if (i + 1 < CP_TO_POD_VERIFICATION_ATTEMPTS) {
          await sleep(CP_TO_POD_VERIFICATION_DELAY_MS)
        }
      }
    }

    if (roundVerified) {
      break
    }
    core.warning(
      `execCpToPod: listing verification did not converge for ${containerPath} on transfer round ${round}/${CP_TO_POD_SYNC_ROUNDS}: ${lastSummary}; retrying transfer`
    )
  }

  if (!verified) {
    throw new Error(
      `execCpToPod: listing verification did not converge for ${containerPath} after ${CP_TO_POD_SYNC_ROUNDS} transfer round(s); ${lastSummary}`
    )
  }
}

// ---------------------------------------------------------------------------
// execCpFromPod transfer resilience
//
// The pod-to-runner sync streams a tar archive over the k8s exec channel. On
// nodes without a locally installed runner that channel can be very slow
// (~0.13 MiB/s) and the peer closes it after a while, leaving a truncated tar
// stream. tar-stream reports that asynchronously through `error`
// ("Unexpected end of data"); without a listener it becomes an uncaught
// exception that kills the hook process. The helpers below turn every
// transfer failure into a retryable rejection, bound each attempt and the
// whole sync, and make sure only a completely extracted staging directory is
// ever published.
// ---------------------------------------------------------------------------

const CP_FROM_POD_MAX_ATTEMPTS = 5
const CP_FROM_POD_BACKOFF_BASE_MS = 1000
const CP_FROM_POD_BACKOFF_MAX_MS = 30 * 1000
const CP_FROM_POD_ATTEMPT_TIMEOUT_MS = 15 * 60 * 1000
const CP_FROM_POD_DEADLINE_MS = 2 * 60 * 60 * 1000
const CP_FROM_POD_SLOW_WARN_MS = 60 * 1000
const CP_FROM_POD_VERIFY_ATTEMPTS = 3
const CP_FROM_POD_VERIFY_DELAY_MS = 1000
const CP_FROM_POD_TRUNCATION_PATTERN =
  /unexpected end of (data|file)|premature close|unexpected eof|truncated|socket hang up|ECONNRESET|aborted/i

interface CpFromPodSettings {
  maxAttempts: number
  backoffBaseMs: number
  backoffMaxMs: number
  attemptTimeoutMs: number
  deadlineMs: number
  slowWarnMs: number
  excludePatterns: string[]
  excludeMatchers: RegExp[]
}

interface TransferProgress {
  bytes: number
}

interface SyncDirectorySignature {
  files: number
  bytes: number
  latestMtimeSeconds: number
}

interface LocalSyncEntry {
  rel: string
  size: number
  mtimeSeconds: number
}

function envPositiveInt(name: string, fallback: number): number {
  const raw = process.env[name]
  if (!raw) {
    return fallback
  }
  const value = parseInt(raw, 10)
  return isNaN(value) || value <= 0 ? fallback : value
}

function cpFromPodSettings(): CpFromPodSettings {
  const excludePatterns = (process.env['HOOKS_SYNC_EXCLUDE'] || '')
    .split(',')
    .map(pattern => pattern.trim().replace(/^\.\//, ''))
    .filter(pattern => pattern.length > 0)
  return {
    maxAttempts: envPositiveInt(
      'HOOKS_SYNC_MAX_ATTEMPTS',
      CP_FROM_POD_MAX_ATTEMPTS
    ),
    backoffBaseMs: envPositiveInt(
      'HOOKS_SYNC_BACKOFF_BASE_MS',
      CP_FROM_POD_BACKOFF_BASE_MS
    ),
    backoffMaxMs: envPositiveInt(
      'HOOKS_SYNC_BACKOFF_MAX_MS',
      CP_FROM_POD_BACKOFF_MAX_MS
    ),
    attemptTimeoutMs: envPositiveInt(
      'HOOKS_SYNC_ATTEMPT_TIMEOUT_MS',
      CP_FROM_POD_ATTEMPT_TIMEOUT_MS
    ),
    deadlineMs: envPositiveInt(
      'HOOKS_SYNC_DEADLINE_MS',
      CP_FROM_POD_DEADLINE_MS
    ),
    slowWarnMs: envPositiveInt(
      'HOOKS_SYNC_SLOW_WARN_MS',
      CP_FROM_POD_SLOW_WARN_MS
    ),
    excludePatterns,
    excludeMatchers: excludePatterns.map(pattern => globToRegExp(pattern))
  }
}

// Converts a comma-separated exclude glob (relative to the synced directory)
// into a matcher that also covers everything below a matched directory.
function globToRegExp(glob: string): RegExp {
  const normalized = glob.replace(/^\.\//, '')
  let source = ''
  for (let i = 0; i < normalized.length; i++) {
    const char = normalized[i]
    if (char === '*') {
      if (normalized[i + 1] === '*') {
        source += '.*'
        i++
        if (normalized[i + 1] === '/') {
          i++
        }
      } else {
        source += '[^/]*'
      }
    } else if (char === '?') {
      source += '[^/]'
    } else if ('.+^${}()|[]\\'.includes(char)) {
      source += `\\${char}`
    } else {
      source += char
    }
  }
  // A pattern without a slash matches a path component at any depth, the same
  // way `tar --exclude` treats it. Patterns with a slash are relative to the
  // synced directory.
  const anchor = normalized.includes('/') ? '^(?:\\./)?' : '(?:^|/)'
  return new RegExp(`${anchor}${source}(?:/.*)?$`)
}

function isExcludedSyncPath(relPath: string, matchers: RegExp[]): boolean {
  if (matchers.length === 0) {
    return false
  }
  const normalized = relPath.replace(/^\.\//, '')
  for (const matcher of matchers) {
    if (matcher.test(normalized)) {
      return true
    }
  }
  return false
}

function hashSortedListing(lines: string[]): string {
  const sorted = lines
    .slice()
    .sort((left, right) => (left < right ? -1 : left > right ? 1 : 0))
  const hash = createHash('sha256')
  hash.update(`${sorted.join('\n')}\n`)
  return hash.digest('hex')
}

function listingName(line: string): string {
  const separator = line.indexOf(' ')
  return separator === -1 ? line : line.slice(separator + 1)
}

function filterExcludedListing(lines: string[], matchers: RegExp[]): string[] {
  if (matchers.length === 0) {
    return lines
  }
  return lines.filter(line => !isExcludedSyncPath(listingName(line), matchers))
}

interface ListingMismatch {
  summary: string
  onlyInWant: string[]
  onlyInGot: string[]
  sizeDiff: string[]
}

// Produces a compact, bounded description of how two directory listings
// differ. Used in debug logs and in warning/error messages so a future
// verification failure names the offending files without dumping an entire
// /__w/_temp tree into the job log.
function analyzeListingMismatch(
  wantLines: string[],
  gotLines: string[],
  wantLabel: string,
  gotLabel: string
): ListingMismatch {
  const wantMap = new Map(
    wantLines.map(l => [l.replace(/^\d+ /, ''), l.split(' ')[0]])
  )
  const gotMap = new Map(
    gotLines.map(l => [l.replace(/^\d+ /, ''), l.split(' ')[0]])
  )
  const onlyInWant = wantLines.filter(l => !gotMap.has(l.replace(/^\d+ /, '')))
  const onlyInGot = gotLines.filter(l => !wantMap.has(l.replace(/^\d+ /, '')))
  const sizeDiff = wantLines
    .filter(l => {
      const name = l.replace(/^\d+ /, '')
      return gotMap.has(name) && gotMap.get(name) !== wantMap.get(name)
    })
    .map(l => {
      const name = l.replace(/^\d+ /, '')
      return `${name}: ${wantLabel}=${wantMap.get(name)} ${gotLabel}=${gotMap.get(name)}`
    })

  const sample = (items: string[]): string[] => items.slice(0, 5)
  const parts = [
    `${wantLabel} files=${wantLines.length}, ${gotLabel} files=${gotLines.length}`
  ]
  if (onlyInWant.length) {
    parts.push(
      `only in ${wantLabel} (${onlyInWant.length}): ${JSON.stringify(sample(onlyInWant))}`
    )
  }
  if (onlyInGot.length) {
    parts.push(
      `only in ${gotLabel} (${onlyInGot.length}): ${JSON.stringify(sample(onlyInGot))}`
    )
  }
  if (sizeDiff.length) {
    parts.push(
      `size mismatch (${sizeDiff.length}): ${JSON.stringify(sample(sizeDiff))}`
    )
  }
  return { summary: parts.join('; '), onlyInWant, onlyInGot, sizeDiff }
}

// `stat -c '%Y %s %n'` prints "<mtime> <size> <name>" for every file below dir.
// Both GNU and busybox stat support this format; busybox find lacks -printf.
function syncDirectoryStatCommand(dir: string): string {
  return listFilesStatCommand(dir, '%Y %s %n')
}

function signatureFromStatLines(
  lines: string[],
  matchers: RegExp[]
): SyncDirectorySignature {
  const signature: SyncDirectorySignature = {
    files: 0,
    bytes: 0,
    latestMtimeSeconds: 0
  }
  for (const line of lines) {
    const first = line.indexOf(' ')
    const second = first === -1 ? -1 : line.indexOf(' ', first + 1)
    if (first === -1 || second === -1) {
      continue
    }
    if (isExcludedSyncPath(line.slice(second + 1), matchers)) {
      continue
    }
    const mtime = parseInt(line.slice(0, first), 10)
    const size = parseInt(line.slice(first + 1, second), 10)
    if (isNaN(mtime) || isNaN(size)) {
      continue
    }
    signature.files++
    signature.bytes += size
    if (mtime > signature.latestMtimeSeconds) {
      signature.latestMtimeSeconds = mtime
    }
  }
  return signature
}

function walkLocalDirectory(dir: string): LocalSyncEntry[] {
  const entries: LocalSyncEntry[] = []
  const visit = (relative: string): void => {
    let children: fs.Dirent[]
    try {
      children = fs.readdirSync(relative ? path.join(dir, relative) : dir, {
        withFileTypes: true
      })
    } catch (readError) {
      core.debug(
        `[cpFromPod] cannot read ${relative || dir}: ${String(readError)}`
      )
      return
    }
    for (const child of children) {
      const childRel = relative ? `${relative}/${child.name}` : child.name
      if (child.name.includes('_runner_hook_responses')) {
        continue
      }
      if (child.isDirectory()) {
        visit(childRel)
      } else if (child.isFile()) {
        try {
          const stat = fs.statSync(path.join(dir, childRel))
          entries.push({
            rel: `./${childRel}`,
            size: stat.size,
            mtimeSeconds: Math.floor(stat.mtimeMs / 1000)
          })
        } catch (statError) {
          core.debug(
            `[cpFromPod] cannot stat ${childRel}: ${String(statError)}`
          )
        }
      }
    }
  }
  visit('')
  return entries
}

function localSyncSignature(
  dir: string,
  matchers: RegExp[]
): SyncDirectorySignature {
  const signature: SyncDirectorySignature = {
    files: 0,
    bytes: 0,
    latestMtimeSeconds: 0
  }
  for (const entry of walkLocalDirectory(dir)) {
    if (isExcludedSyncPath(entry.rel, matchers)) {
      continue
    }
    signature.files++
    signature.bytes += entry.size
    if (entry.mtimeSeconds > signature.latestMtimeSeconds) {
      signature.latestMtimeSeconds = entry.mtimeSeconds
    }
  }
  return signature
}

function localSyncListing(dir: string): string[] {
  return walkLocalDirectory(dir).map(entry => `${entry.size} ${entry.rel}`)
}

function signaturesEqual(
  left: SyncDirectorySignature,
  right: SyncDirectorySignature
): boolean {
  return (
    left.files === right.files &&
    left.bytes === right.bytes &&
    left.latestMtimeSeconds === right.latestMtimeSeconds
  )
}

// Removes a directory even when tar-fs still holds short-lived file handles
// open (Windows needs the retries; on Linux the first attempt succeeds).
function removeSyncDirectory(dir: string): void {
  fs.rmSync(dir, {
    recursive: true,
    force: true,
    maxRetries: 10,
    retryDelay: 100
  })
}

function errorText(error: unknown): string {
  if (error instanceof Error) {
    return error.message
  }
  return String(error)
}

function isTruncatedStreamError(error: unknown): boolean {
  return CP_FROM_POD_TRUNCATION_PATTERN.test(errorText(error))
}

function formatTransferRate(bytes: number, elapsedMs: number): string {
  if (elapsedMs <= 0) {
    return 'n/a'
  }
  return (bytes / (1024 * 1024) / (elapsedMs / 1000)).toFixed(3)
}

// Compares the pod-side directory with the runner-side snapshot. Uses file
// count, total size and the newest mtime so an unchanged directory skips the
// whole transfer. Errors fall back to transferring (the safe default).
async function isPodSyncUnchanged(
  podName: string,
  containerPath: string,
  targetRunnerPath: string,
  settings: CpFromPodSettings
): Promise<boolean> {
  if (!fs.existsSync(targetRunnerPath)) {
    return false
  }
  try {
    const { lines } = await execCalculateOutputHashSorted(
      podName,
      JOB_CONTAINER_NAME,
      ['sh', '-c', syncDirectoryStatCommand(containerPath)]
    )
    const podSignature = signatureFromStatLines(lines, settings.excludeMatchers)
    const runnerSignature = localSyncSignature(
      targetRunnerPath,
      settings.excludeMatchers
    )
    core.debug(
      `[cpFromPod] signature pod=${JSON.stringify(podSignature)} runner=${JSON.stringify(runnerSignature)}`
    )
    return signaturesEqual(podSignature, runnerSignature)
  } catch (error) {
    core.debug(
      `[cpFromPod] signature comparison failed, transferring: ${errorText(error)}`
    )
    return false
  }
}

// Builds the tar extraction sink shared by both transfer modes.
//
// tar-fs opens a write stream per file entry asynchronously. When the archive
// turns out to be truncated, entries may still start writing after the attempt
// was aborted; on Windows such a handle keeps the staging directory
// undeletable. Tracking the streams lets us close them, and a discarded sink
// prevents late entries from touching the filesystem at all.
function createStagingSink(
  stagingRoot: string,
  progress: TransferProgress
): { writerStream: ReturnType<typeof tar.extract>; abort: () => void } {
  let aborted = false
  const openWriteStreams = new Set<stream.Writable>()
  // `fs` is a module namespace object with getter-only properties, so a
  // prototype based overlay cannot be written to; copy the helpers instead.
  const trackingFs = Object.assign({}, fs)
  trackingFs.createWriteStream = ((
    filePath: fs.PathLike,
    options?: unknown
  ): fs.WriteStream => {
    if (aborted) {
      return new stream.Writable({
        write: (_chunk, _encoding, callback) => callback()
      }) as unknown as fs.WriteStream
    }
    const createWriteStream = fs.createWriteStream as unknown as (
      path: fs.PathLike,
      streamOptions?: unknown
    ) => fs.WriteStream
    const writeStream = createWriteStream(filePath, options)
    openWriteStreams.add(writeStream)
    writeStream.on('close', () => openWriteStreams.delete(writeStream))
    return writeStream
  }) as typeof fs.createWriteStream
  // tar-fs runs mkdir for every entry before opening its write stream. After
  // an abort a late mkdir would re-create the staging directory the caller
  // has just removed, so it becomes a no-op as well.
  trackingFs.mkdir = ((
    dirPath: fs.PathLike,
    options: fs.MakeDirectoryOptions,
    callback: fs.NoParamCallback
  ) => {
    if (aborted) {
      callback(null)
      return
    }
    fs.mkdir(dirPath, options, callback)
  }) as unknown as typeof fs.mkdir

  const writerStream = tar.extract(stagingRoot, { fs: trackingFs })

  // Count received bytes without inserting another stream into the pipe.
  const originalWrite = writerStream.write.bind(writerStream) as (
    chunk: Buffer | string,
    encoding?: string,
    callback?: (error?: Error | null) => void
  ) => boolean
  writerStream.write = ((
    chunk: Buffer | string,
    encodingOrCallback?: string | ((error?: Error | null) => void),
    callback?: (error?: Error | null) => void
  ): boolean => {
    progress.bytes +=
      typeof chunk === 'string' ? Buffer.byteLength(chunk) : chunk.length
    if (typeof encodingOrCallback === 'function') {
      return originalWrite(chunk, undefined, encodingOrCallback)
    }
    return originalWrite(chunk, encodingOrCallback, callback)
  }) as typeof writerStream.write

  const abort = (): void => {
    aborted = true
    try {
      if (!writerStream.destroyed) {
        writerStream.destroy()
      }
    } catch (destroyError) {
      core.debug(
        `[cpFromPod] destroying the extract stream failed: ${errorText(destroyError)}`
      )
    }
    openWriteStreams.forEach(writeStream => {
      try {
        writeStream.destroy()
      } catch (destroyError) {
        core.debug(
          `[cpFromPod] destroying a staged write stream failed: ${errorText(destroyError)}`
        )
      }
    })
    openWriteStreams.clear()
  }

  return { writerStream, abort }
}

// ---------------------------------------------------------------------------
// Direct pod-to-pod transfer (opt-in: HOOKS_SYNC_MODE=direct)
//
// The exec based transfer above tunnels the tar stream through the API
// server: runner pod -> apiserver -> kubelet -> job container. When the
// apiserver runs in another site than the job pods (cloud managed control
// plane, lab workers), every byte crosses that slow link twice and large
// /__w/_temp trees get truncated. In direct mode the job container pushes the
// very same tar stream straight to the runner pod over the pod network; the
// exec channel is only used to start the sender and carries no payload.
//
// Any direct failure falls back to the exec channel, and after
// DIRECT_SYNC_MAX_CONSECUTIVE_FAILURES failures the mode is disabled for the
// rest of the process, so a missing bash in the job container can never make
// the sync harder than it is today.
// ---------------------------------------------------------------------------

const DIRECT_SYNC_MAX_CONSECUTIVE_FAILURES = 2
// Upper bound on the token line; the token itself is 32 hex characters, so
// anything larger is either a bug or an attacker probing the port.
const HANDSHAKE_MAX_BYTES = 128
// Per-direction budgets: a failing direction must not spend the other
// direction's direct attempts. Both counters live for the whole hook process.
let directSyncFromPodConsecutiveFailures = 0
let directSyncToPodConsecutiveFailures = 0

function syncModeIsDirect(): boolean {
  return (
    (process.env['HOOKS_SYNC_MODE'] || '').trim().toLowerCase() === 'direct'
  )
}

function directSyncMaxFailures(): number {
  return envPositiveInt(
    'HOOKS_SYNC_DIRECT_MAX_FAILURES',
    DIRECT_SYNC_MAX_CONSECUTIVE_FAILURES
  )
}

// Constant-time comparison for the one-time handshake token, shared by both
// transfer directions. Length is checked first so timingSafeEqual never sees
// buffers of different sizes.
function tokenMatchesHex(expected: string, received: string): boolean {
  const expectedBuf = Buffer.from(expected, 'utf8')
  const actualBuf = Buffer.from(received, 'utf8')
  return (
    actualBuf.length === expectedBuf.length &&
    timingSafeEqual(expectedBuf, actualBuf)
  )
}

// The listener binds to the pod IP, which any in-cluster client can reach.
// Dropping an unauthenticated peer (instead of failing the whole attempt)
// keeps a monitoring probe or security scanner from permanently disabling
// direct mode with two accidental hits. The attempt-level timeout still
// bounds how long a bad peer can hold the listener open.
function dropUnauthenticatedSocket(
  direction: 'cpFromPod' | 'cpToPod',
  socket: net.Socket,
  sockets: Set<net.Socket>,
  reason: string
): void {
  core.debug(`[${direction}] dropping unauthenticated connection: ${reason}`)
  sockets.delete(socket)
  try {
    socket.destroy()
  } catch (destroyError) {
    core.debug(
      `[${direction}] destroying an unauthenticated socket failed: ${errorText(destroyError)}`
    )
  }
}

const CP_TO_POD_DIRECT_TIMEOUT_MS = 15 * 60 * 1000

function shQuote(value: string): string {
  return `'${value.replace(/'/g, `'\\''`)}'`
}

// The address the job container connects back to: the runner pod IP unless an
// explicit override is configured.
async function getSyncListenAddress(): Promise<string> {
  const override = (process.env['HOOKS_SYNC_LISTEN_IP'] || '').trim()
  if (override) {
    return override
  }
  const pod = await readPod(getRunnerPodName())
  const podIP = pod.status?.podIP
  if (!podIP) {
    throw new Error('the runner pod has no podIP yet')
  }
  return podIP
}

// bash /dev/tcp needs brackets around IPv6 literals; Node's net.listen takes
// the raw address, so only the script side gets the brackets.
function devTcpAddress(address: string): string {
  return address.includes(':') ? `[${address}]` : address
}

// Runs one direct transfer attempt: the runner pod listens on an ephemeral
// port bound to its own pod IP, and the job container opens one connection to
// it, sends a one-time token, then streams
//   tar cf - <excludes> -C <parent> <dirname>
// over that connection, so the payload never goes through the API server.
async function transferTarFromPodDirectOnce(
  podName: string,
  containerPath: string,
  stagingRoot: string,
  settings: CpFromPodSettings,
  timeoutMs: number,
  progress: TransferProgress
): Promise<void> {
  const listenAddress = await getSyncListenAddress()

  const containerPaths = containerPath.split('/')
  const dirname = containerPaths.pop() as string
  const parentDir = containerPaths.join('/') || '/'

  const sink = createStagingSink(stagingRoot, progress)
  const writerStream = sink.writerStream
  const errStream = new WritableStreamBuffer()

  const transferToken = randomBytes(16).toString('hex')

  const server = net.createServer()
  const sockets = new Set<net.Socket>()
  // Only one peer may feed the shared extract stream. Unauthenticated probes
  // can arrive in parallel and are dropped individually without failing the
  // attempt, so the real job connection is never displaced by a scanner.
  let authenticatedSocket: net.Socket | undefined
  let execSocket: { close: () => void } | undefined

  try {
    await new Promise<void>((resolve, reject) => {
      let settled = false
      let timer: ReturnType<typeof setTimeout> | undefined

      const settle = (failure?: unknown): void => {
        if (settled) {
          return
        }
        settled = true
        if (timer) {
          clearTimeout(timer)
        }
        sink.abort()
        sockets.forEach(socket => {
          try {
            socket.destroy()
          } catch (destroyError) {
            core.debug(
              `[cpFromPod] destroying a direct-transfer socket failed: ${errorText(destroyError)}`
            )
          }
        })
        sockets.clear()
        try {
          server.close()
        } catch (closeError) {
          core.debug(
            `[cpFromPod] closing the direct-transfer listener failed: ${errorText(closeError)}`
          )
        }
        try {
          execSocket?.close()
        } catch (closeError) {
          core.debug(
            `[cpFromPod] closing the exec socket failed: ${errorText(closeError)}`
          )
        }
        if (failure === undefined) {
          resolve()
        } else {
          reject(
            failure instanceof Error ? failure : new Error(errorText(failure))
          )
        }
      }

      writerStream.on('error', (streamError: Error) => settle(streamError))
      writerStream.on('finish', () => settle())
      writerStream.on(
        'entry',
        (_header: unknown, entryStream: stream.Readable) => {
          entryStream.on('error', (entryError: Error) => settle(entryError))
        }
      )

      timer = setTimeout(() => {
        settle(
          new Error(
            `direct transfer timed out after ${timeoutMs}ms (${progress.bytes} bytes received)`
          )
        )
      }, timeoutMs)

      server.on('connection', (socket: net.Socket) => {
        if (authenticatedSocket) {
          dropUnauthenticatedSocket(
            'cpFromPod',
            socket,
            sockets,
            'an authenticated connection already exists'
          )
          return
        }
        sockets.add(socket)

        // The port is reachable by every pod in the cluster, so the first
        // bytes on the wire must be the one-time token handed to the job
        // container through the exec command. A peer that fails to prove it
        // is dropped; it must never fail the transfer or evict the real job
        // connection from the listener.
        let pending = Buffer.alloc(0)
        let authenticated = false
        let archiveEnded = false

        socket.on('error', (socketError: Error) => {
          if (authenticated) {
            settle(socketError)
          } else {
            dropUnauthenticatedSocket(
              'cpFromPod',
              socket,
              sockets,
              `socket error: ${errorText(socketError)}`
            )
          }
        })
        socket.on('close', () => {
          sockets.delete(socket)
          // A connection that dies without 'error'/'end' (some half-close
          // sequences) would otherwise leave the extract stream open and the
          // attempt hanging until the full attempt timeout.
          if (authenticated && !archiveEnded && !settled) {
            settle(
              new Error(
                'authenticated connection closed before the archive completed'
              )
            )
          }
        })
        socket.on('data', (chunk: Buffer) => {
          if (authenticated) {
            if (!writerStream.write(chunk)) {
              socket.pause()
            }
            return
          }
          pending = Buffer.concat([pending, chunk])
          const newline = pending.indexOf(0x0a)
          if (newline === -1) {
            if (pending.length > HANDSHAKE_MAX_BYTES) {
              dropUnauthenticatedSocket(
                'cpFromPod',
                socket,
                sockets,
                'handshake exceeded its size limit'
              )
            }
            return
          }
          const received = pending.subarray(0, newline).toString('utf8')
          const remainder = pending.subarray(newline + 1)
          if (!tokenMatchesHex(transferToken, received)) {
            dropUnauthenticatedSocket(
              'cpFromPod',
              socket,
              sockets,
              'invalid token'
            )
            return
          }
          authenticated = true
          authenticatedSocket = socket
          pending = Buffer.alloc(0)
          writerStream.on('drain', () => socket.resume())
          if (remainder.length && !writerStream.write(remainder)) {
            socket.pause()
          }
        })
        socket.on('end', () => {
          if (!authenticated) {
            dropUnauthenticatedSocket(
              'cpFromPod',
              socket,
              sockets,
              'connection closed before authenticating'
            )
            return
          }
          archiveEnded = true
          // tar-stream settles the attempt on 'finish' once the archive is
          // flushed to disk; ending the extract stream is what starts that.
          writerStream.end()
        })
      })
      server.on('error', (serverError: Error) => settle(serverError))

      server.listen(0, listenAddress, () => {
        const port = (server.address() as net.AddressInfo).port
        const excludeArgs = settings.excludePatterns
          .map(pattern => `--exclude=${shQuote(pattern)}`)
          .join(' ')
        // `exec 3<>` keeps a single descriptor for the token and the archive,
        // so the handshake and the payload share one connection.
        const script =
          `exec 3<>/dev/tcp/${devTcpAddress(listenAddress)}/${port} || exit 1\n` +
          `printf '%s\\n' ${shQuote(transferToken)} >&3\n` +
          `exec tar cf - ${excludeArgs ? `${excludeArgs} ` : ''}` +
          `-C ${shQuote(parentDir)} ${shQuote(dirname)} >&3`

        new k8s.Exec(kc)
          .exec(
            namespace(),
            podName,
            JOB_CONTAINER_NAME,
            ['bash', '-c', script],
            null,
            errStream,
            null,
            false,
            (status: k8s.V1Status) => {
              const details = errStream.size()
                ? `: ${String(errStream.getContentsAsString()).trim()}`
                : ''
              if (status.status !== 'Success') {
                settle(
                  new Error(
                    `pod-side tar exited with status '${status.status}'${details}`
                  )
                )
                return
              }
              if (errStream.size()) {
                settle(new Error(`pod-side tar reported an error${details}`))
              }
              // Do not resolve here: the extraction stream still has to be
              // flushed to disk; 'finish' settles the attempt.
            }
          )
          .then(webSocket => {
            execSocket = webSocket
            if (settled) {
              try {
                webSocket.close()
              } catch (closeError) {
                core.debug(
                  `[cpFromPod] closing a late exec socket failed: ${errorText(closeError)}`
                )
              }
            }
          })
          .catch((execError: unknown) => settle(execError))
      })
    })
  } finally {
    sink.abort()
    try {
      server.close()
    } catch (closeError) {
      core.debug(
        `[cpFromPod] closing the direct-transfer listener failed: ${errorText(closeError)}`
      )
    }
  }
}

// Reverse direction of transferTarFromPodDirectOnce: push a runner-side
// directory into the job container without sending the tar payload through
// the API server. The runner listens on its pod IP, exec only starts a small
// bash command in the job container, and that container connects back over
// the pod network, authenticates with a one-time token, then extracts the
// streamed archive. The exec channel carries no payload bytes.
async function transferTarToPodDirectOnce(
  podName: string,
  runnerPath: string,
  containerPath: string,
  timeoutMs: number,
  cleanDestination: boolean
): Promise<void> {
  const listenAddress = await getSyncListenAddress()
  const transferToken = randomBytes(16).toString('hex')

  const server = net.createServer()
  const sockets = new Set<net.Socket>()
  // As above: only the authenticated job connection may receive the tar
  // stream; probes are dropped without consuming the transfer attempt.
  let authenticatedSocket: net.Socket | undefined
  let execSocket: { close: () => void } | undefined
  let packStream: stream.Readable | undefined

  await new Promise<void>((resolve, reject) => {
    let settled = false
    let execSucceeded = false
    let streamFinished = false
    let timer: ReturnType<typeof setTimeout> | undefined

    const settle = (failure?: unknown): void => {
      if (settled) {
        return
      }
      settled = true
      if (timer) {
        clearTimeout(timer)
      }
      try {
        packStream?.destroy()
      } catch (destroyError) {
        core.debug(
          `[cpToPod] destroying the pack stream failed: ${errorText(destroyError)}`
        )
      }
      sockets.forEach(socket => {
        try {
          socket.destroy()
        } catch (destroyError) {
          core.debug(
            `[cpToPod] destroying a direct-transfer socket failed: ${errorText(destroyError)}`
          )
        }
      })
      sockets.clear()
      try {
        server.close()
      } catch (closeError) {
        core.debug(
          `[cpToPod] closing the direct-transfer listener failed: ${errorText(closeError)}`
        )
      }
      try {
        execSocket?.close()
      } catch (closeError) {
        core.debug(
          `[cpToPod] closing the exec socket failed: ${errorText(closeError)}`
        )
      }
      if (failure === undefined) {
        resolve()
      } else {
        reject(
          failure instanceof Error ? failure : new Error(errorText(failure))
        )
      }
    }

    // Both the pod-side extraction and the runner-side archive must finish.
    const maybeSucceed = (): void => {
      if (execSucceeded && streamFinished) {
        settle()
      }
    }

    timer = setTimeout(() => {
      settle(new Error(`direct push timed out after ${timeoutMs}ms`))
    }, timeoutMs)

    server.on('error', serverError => settle(serverError))

    server.on('connection', (socket: net.Socket) => {
      if (authenticatedSocket) {
        dropUnauthenticatedSocket(
          'cpToPod',
          socket,
          sockets,
          'an authenticated connection already exists'
        )
        return
      }
      sockets.add(socket)

      let pending = Buffer.alloc(0)
      let authenticated = false

      socket.on('error', socketError => {
        if (authenticated) {
          settle(socketError)
        } else {
          dropUnauthenticatedSocket(
            'cpToPod',
            socket,
            sockets,
            `socket error: ${errorText(socketError)}`
          )
        }
      })
      socket.on('close', () => {
        sockets.delete(socket)
        // A connection that goes away without an error event would otherwise
        // leave the pack stream pushing into a dead socket while the attempt
        // waits on the exec status until the full attempt timeout. Once the
        // archive finished sending, the peer closing is part of the normal
        // flow and must not fail the attempt.
        if (authenticated && !streamFinished && !settled) {
          settle(
            new Error(
              'authenticated connection closed before the archive finished sending'
            )
          )
        }
      })
      socket.on('data', (chunk: Buffer) => {
        if (authenticated) {
          return
        }
        pending = Buffer.concat([pending, chunk])
        const newline = pending.indexOf(0x0a)
        if (newline === -1) {
          if (pending.length > HANDSHAKE_MAX_BYTES) {
            dropUnauthenticatedSocket(
              'cpToPod',
              socket,
              sockets,
              'handshake exceeded its size limit'
            )
          }
          return
        }
        const received = pending.subarray(0, newline).toString('utf8')
        if (!tokenMatchesHex(transferToken, received)) {
          dropUnauthenticatedSocket('cpToPod', socket, sockets, 'invalid token')
          return
        }
        authenticated = true
        authenticatedSocket = socket
        pending = Buffer.alloc(0)

        // Authenticated: stream the runner-side directory to the pod.
        const pack = tar.pack(runnerPath)
        packStream = pack
        pack.on('error', packError => settle(packError))
        pack.on('data', (data: Buffer) => {
          if (!socket.write(data)) {
            pack.pause()
          }
        })
        socket.on('drain', () => pack.resume())
        pack.on('end', () => {
          streamFinished = true
          // Half-close so the pod-side `tar xf -` observes EOF.
          socket.end()
          maybeSucceed()
        })
      })
    })

    server.listen(0, listenAddress, () => {
      const port = (server.address() as net.AddressInfo).port
      const script =
        `exec 3<>/dev/tcp/${devTcpAddress(listenAddress)}/${port} || exit 1\n` +
        `printf '%s\\n' ${shQuote(transferToken)} >&3\n` +
        // A failed extraction must not be masked: exiting non-zero surfaces
        // the failure through the exec status, so the caller falls back to
        // the exec channel instead of trusting a torn copy. The extraction
        // part is shared with the exec fallback path (podExtractScript) so
        // the fatal-vs-tolerated stderr classification and the read-only
        // rootfs fallback cannot drift apart.
        podExtractScript(containerPath, '<&3', cleanDestination)

      const errStream = new WritableStreamBuffer()
      new k8s.Exec(kc)
        .exec(
          namespace(),
          podName,
          JOB_CONTAINER_NAME,
          ['bash', '-c', script],
          null,
          errStream,
          null,
          false,
          (status: k8s.V1Status) => {
            const details = errStream.size()
              ? `: ${String(errStream.getContentsAsString()).trim()}`
              : ''
            if (status.status !== 'Success' || errStream.size()) {
              settle(
                new Error(
                  `pod-side extraction exited with '${status.status}'${details}`
                )
              )
              return
            }
            execSucceeded = true
            maybeSucceed()
          }
        )
        .then(webSocket => {
          execSocket = webSocket
          if (settled) {
            try {
              webSocket.close()
            } catch (closeError) {
              core.debug(
                `[cpToPod] closing a late exec socket failed: ${errorText(closeError)}`
              )
            }
          }
        })
        .catch(execError => settle(execError))
    })
  })
}

// Runs one transfer attempt. Resolves only after tar-fs finished flushing the
// archive to disk; rejects on any stream error, stderr output, non-Success
// exec status, timeout or transport failure.
async function transferTarFromPodOnce(
  podName: string,
  containerPath: string,
  stagingRoot: string,
  settings: CpFromPodSettings,
  timeoutMs: number,
  progress: TransferProgress
): Promise<void> {
  const containerPaths = containerPath.split('/')
  const dirname = containerPaths.pop() as string
  const command = ['tar', 'cf', '-']
  for (const pattern of settings.excludePatterns) {
    command.push(`--exclude=${pattern}`)
  }
  command.push('-C', containerPaths.join('/') || '/', dirname)

  const exec = new k8s.Exec(kc)

  const sink = createStagingSink(stagingRoot, progress)
  const writerStream = sink.writerStream
  const errStream = new WritableStreamBuffer()

  let socket: { close: () => void } | undefined

  await new Promise<void>((resolve, reject) => {
    let settled = false
    let timer: ReturnType<typeof setTimeout> | undefined

    const settle = (failure?: unknown): void => {
      if (settled) {
        return
      }
      settled = true
      if (timer) {
        clearTimeout(timer)
      }
      sink.abort()
      try {
        socket?.close()
      } catch (closeError) {
        core.debug(
          `[cpFromPod] closing the exec socket failed: ${errorText(closeError)}`
        )
      }
      if (failure === undefined) {
        resolve()
      } else {
        reject(
          failure instanceof Error ? failure : new Error(errorText(failure))
        )
      }
    }

    // tar-stream reports a truncated archive as an asynchronous 'error'
    // ("Unexpected end of data"). The listener stays attached for the whole
    // attempt: a late error after settle() must never become an uncaught
    // exception.
    writerStream.on('error', (streamError: Error) => settle(streamError))
    writerStream.on('finish', () => settle())
    // A truncated archive can also surface on the individual entry streams
    // (tar-stream destroys the open entry with the same error). Directory
    // entries are not consumed by anyone, so without a listener that error
    // becomes an uncaught exception as well.
    writerStream.on(
      'entry',
      (_header: unknown, entryStream: stream.Readable) => {
        entryStream.on('error', (entryError: Error) => settle(entryError))
      }
    )

    timer = setTimeout(() => {
      settle(
        new Error(
          `transfer timed out after ${timeoutMs}ms (${progress.bytes} bytes received)`
        )
      )
    }, timeoutMs)

    exec
      .exec(
        namespace(),
        podName,
        JOB_CONTAINER_NAME,
        command,
        writerStream,
        errStream,
        null,
        false,
        (status: k8s.V1Status) => {
          const details = errStream.size()
            ? `: ${String(errStream.getContentsAsString()).trim()}`
            : ''
          if (status.status !== 'Success') {
            settle(
              new Error(
                `pod-side tar exited with status '${status.status}'${details}`
              )
            )
            return
          }
          if (errStream.size()) {
            settle(new Error(`pod-side tar reported an error${details}`))
          }
          // Do not resolve here: tar-fs may still be flushing buffered data
          // to disk. 'finish'/'error' on writerStream settle the attempt.
        }
      )
      .then(webSocket => {
        socket = webSocket
        if (settled) {
          try {
            webSocket.close()
          } catch (closeError) {
            core.debug(
              `[cpFromPod] closing a late exec socket failed: ${errorText(closeError)}`
            )
          }
        }
      })
      .catch((execError: unknown) => settle(execError))
  })
}

interface PodListingVerification {
  ok: boolean
  summary: string
}

// Compares a freshly extracted staging snapshot with the pod directory. A
// mismatch means the snapshot is torn (pod changed while tar streamed it);
// re-listing the same staging copy can never converge, so return immediately
// and let the caller retry the whole transfer. Only transient listing exec
// failures are retried here.
async function verifyPodSnapshot(
  podName: string,
  containerPath: string,
  stagingPath: string,
  settings: CpFromPodSettings
): Promise<PodListingVerification> {
  let lastSummary = ''
  for (let i = 0; i < CP_FROM_POD_VERIFY_ATTEMPTS; i++) {
    try {
      const { lines: wantLines } = await execCalculateOutputHashSorted(
        podName,
        JOB_CONTAINER_NAME,
        ['sh', '-c', listDirAllCommand(containerPath)]
      )

      const gotLines = localSyncListing(stagingPath)
      const filteredWant = filterExcludedListing(
        wantLines,
        settings.excludeMatchers
      )
      const filteredGot = filterExcludedListing(
        gotLines,
        settings.excludeMatchers
      )
      const want = hashSortedListing(filteredWant)
      const got = hashSortedListing(filteredGot)

      if (got !== want) {
        const diff = analyzeListingMismatch(
          filteredWant,
          filteredGot,
          'pod',
          'staging'
        )
        core.debug(
          `[cpFromPod hash mismatch attempt ${i + 1}/${CP_FROM_POD_VERIFY_ATTEMPTS}] want='${want}' got='${got}'`
        )
        core.debug(
          `[cpFromPod] pod file count=${filteredWant.length} staging file count=${filteredGot.length}`
        )
        core.debug(
          `[cpFromPod] only in pod:    ${JSON.stringify(diff.onlyInWant)}`
        )
        core.debug(
          `[cpFromPod] only in staging: ${JSON.stringify(diff.onlyInGot)}`
        )
        core.debug(
          `[cpFromPod] size mismatch:  ${JSON.stringify(diff.sizeDiff)}`
        )
        return { ok: false, summary: diff.summary }
      }
      return { ok: true, summary: '' }
    } catch (error) {
      lastSummary = `pod-side listing failed: ${errorText(error)}`
      core.debug(
        `Verification attempt ${i + 1}/${CP_FROM_POD_VERIFY_ATTEMPTS} failed: ${errorText(error)}`
      )
      if (i + 1 < CP_FROM_POD_VERIFY_ATTEMPTS) {
        await sleep(CP_FROM_POD_VERIFY_DELAY_MS)
      }
    }
  }
  return { ok: false, summary: lastSummary }
}

export async function execCpFromPod(
  podName: string,
  containerPath: string,
  parentRunnerPath: string
): Promise<void> {
  const startedAt = Date.now()
  let syncError: unknown = undefined
  try {
    await execCpFromPodImpl(podName, containerPath, parentRunnerPath)
  } catch (error) {
    syncError = error
    throw error
  } finally {
    await completeFileSync(
      'pod_to_runner',
      Date.now() - startedAt,
      syncError,
      syncError === undefined
        ? undefined
        : await fileSyncFailureDetails(podName, containerPath)
    )
  }
}

async function execCpFromPodImpl(
  podName: string,
  containerPath: string,
  parentRunnerPath: string
): Promise<void> {
  const basename = path.basename(containerPath)
  const targetRunnerPath = `${parentRunnerPath}/${basename}`
  core.debug(
    `Copying from pod ${podName} ${containerPath} to ${targetRunnerPath}`
  )

  // Extract into a staging directory next to the target and swap it in with
  // rename() only after the transfer completed. The previous implementation
  // deleted the target first and streamed the tar directly into its final
  // location; while that network-bound transfer (seconds, possibly retried)
  // was in flight, the target was missing or partially populated. The runner
  // processes file commands from step output (e.g. `::add-matcher::`) while
  // this sync runs and resolves the referenced files against the runner-side
  // copy, so a partially populated target made those reads fail
  // intermittently ("Could not find file .../mypy.json").
  //
  // With the staging + rename swap the target always holds a complete
  // snapshot: the previous one until the swap, the new one after it. The swap
  // itself is two metadata operations, which shrinks the missing-file window
  // from the full transfer duration to sub-millisecond. Replacing the whole
  // directory also keeps the original motivation of the clear-before-extract
  // behavior: files deleted inside the pod (e.g. git-credentials removed by
  // checkout cleanup) no longer linger on the runner side, so the permanent
  // hash mismatch that motivated clearing the target cannot reappear.
  const stagingRoot = `${parentRunnerPath}/.${basename}.incoming`
  const stagingPath = `${stagingRoot}/${basename}`
  const trashPath = `${parentRunnerPath}/.${basename}.trash`

  const settings = cpFromPodSettings()
  const startedAt = Date.now()

  // Leftovers from an interrupted run are never a complete snapshot and must
  // not be published, so drop them before doing anything else.
  removeSyncDirectory(stagingRoot)
  removeSyncDirectory(trashPath)

  if (
    await isPodSyncUnchanged(podName, containerPath, targetRunnerPath, settings)
  ) {
    core.debug(
      `[cpFromPod] ${containerPath} is unchanged since the last sync; skipping transfer (${Date.now() - startedAt}ms)`
    )
    return
  }

  let backoffMs = settings.backoffBaseMs
  let lastError: unknown
  let attemptsMade = 0
  let lastBytes = 0
  let totalBytes = 0
  let verified = false
  let lastVerificationSummary = ''
  let lastFailureKind: 'transfer' | 'verification' = 'transfer'

  for (let attempt = 1; attempt <= settings.maxAttempts; attempt++) {
    const remainingMs = settings.deadlineMs - (Date.now() - startedAt)
    if (remainingMs <= 0) {
      core.debug(
        `[cpFromPod] overall deadline of ${settings.deadlineMs}ms exceeded before attempt ${attempt}`
      )
      break
    }

    attemptsMade = attempt
    recordFileSyncAttempt('pod_to_runner')
    const progress: TransferProgress = { bytes: 0 }
    // Start from a clean staging area so a retry never mixes with partial
    // content left behind by a previous failed attempt.
    removeSyncDirectory(stagingRoot)
    fs.mkdirSync(stagingRoot, { recursive: true })
    const attemptStartedAt = Date.now()
    let attemptFailed = false

    try {
      let directSucceeded = false
      if (
        syncModeIsDirect() &&
        directSyncFromPodConsecutiveFailures < directSyncMaxFailures()
      ) {
        try {
          await transferTarFromPodDirectOnce(
            podName,
            containerPath,
            stagingRoot,
            settings,
            Math.min(settings.attemptTimeoutMs, remainingMs),
            progress
          )
          directSucceeded = true
        } catch (directError) {
          directSyncFromPodConsecutiveFailures++
          // The partial staging content from the failed direct attempt must
          // not be mixed with the fallback transfer.
          removeSyncDirectory(stagingRoot)
          fs.mkdirSync(stagingRoot, { recursive: true })
          core.warning(
            `[cpFromPod] direct pod-to-pod transfer failed (${errorText(directError)}); falling back to the exec channel`
          )
          await transferTarFromPodOnce(
            podName,
            containerPath,
            stagingRoot,
            settings,
            Math.min(settings.attemptTimeoutMs, remainingMs),
            progress
          )
        }
      } else {
        await transferTarFromPodOnce(
          podName,
          containerPath,
          stagingRoot,
          settings,
          Math.min(settings.attemptTimeoutMs, remainingMs),
          progress
        )
      }
      // Only a successful *direct* transfer clears the failure streak. A
      // fallback to exec means the direct channel is still unhealthy, so the
      // counter must be retained; otherwise the disable-after-N guard never
      // trips and every sync keeps paying for a failed direct attempt.
      if (directSucceeded) {
        directSyncFromPodConsecutiveFailures = 0
      }
      totalBytes += progress.bytes
      lastBytes = progress.bytes
      const elapsed = Date.now() - attemptStartedAt
      core.debug(
        `[cpFromPod] attempt ${attempt}/${settings.maxAttempts} transferred: ${progress.bytes} bytes in ${elapsed}ms (${formatTransferRate(progress.bytes, elapsed)} MiB/s)`
      )

      const verification = await verifyPodSnapshot(
        podName,
        containerPath,
        stagingPath,
        settings
      )
      if (!verification.ok) {
        // A torn snapshot must not be published: the next step's cpToPod
        // would either propagate the corruption or leave stale pod files
        // behind. Drop staging and re-transfer from the pod instead.
        lastFailureKind = 'verification'
        lastVerificationSummary = verification.summary
        lastError = new Error(
          `hash verification did not converge: ${verification.summary}`
        )
        attemptFailed = true
        removeSyncDirectory(stagingRoot)
        core.warning(
          `execCpFromPod: hash verification did not converge for ${containerPath} on attempt ${attempt}/${settings.maxAttempts}: ${verification.summary}; retrying transfer`
        )
      } else {
        verified = true
        break
      }
    } catch (error) {
      lastFailureKind = 'transfer'
      lastError = error
      lastBytes = progress.bytes
      totalBytes += progress.bytes
      attemptFailed = true
      const elapsed = Date.now() - attemptStartedAt
      removeSyncDirectory(stagingRoot)
      const classification = isTruncatedStreamError(error)
        ? 'truncated stream'
        : 'transfer error'
      core.debug(
        `[cpFromPod] attempt ${attempt}/${settings.maxAttempts} failed (${classification}) after ${elapsed}ms: ${lastBytes} bytes received (${formatTransferRate(lastBytes, elapsed)} MiB/s): ${errorText(error)}`
      )
    }

    if (attemptFailed) {
      if (attempt >= settings.maxAttempts) {
        break
      }
      if (Date.now() - startedAt + backoffMs >= settings.deadlineMs) {
        core.debug(
          `[cpFromPod] overall deadline of ${settings.deadlineMs}ms would be exceeded by the next retry; giving up`
        )
        break
      }
      await sleep(backoffMs)
      backoffMs = Math.min(backoffMs * 2, settings.backoffMaxMs)
    }
  }

  if (!verified) {
    removeSyncDirectory(stagingRoot)
    if (lastFailureKind === 'verification' && lastVerificationSummary) {
      throw new Error(
        `execCpFromPod: hash verification did not converge for ${containerPath} after ${attemptsMade} attempt(s); last mismatch: ${lastVerificationSummary}; the runner-side copy was left untouched`
      )
    }
    throw new Error(
      `execCpFromPod: incomplete transfer of ${containerPath} from pod ${podName} after ${attemptsMade} attempt(s), ${lastBytes} bytes received in the last attempt (${lastError ? errorText(lastError) : 'overall deadline exceeded'}); the runner-side copy was left untouched`
    )
  }

  if (!fs.existsSync(stagingPath)) {
    removeSyncDirectory(stagingRoot)
    throw new Error(
      `execCpFromPod: staged copy ${stagingPath} is missing; nothing to publish`
    )
  }

  // Swap the staged snapshot into place. Staging, target and trash all live
  // under parentRunnerPath, so every rename is a same-filesystem atomic
  // operation. Readers see either the complete old snapshot or the complete
  // new one; the only missing-file window is between the two renames below.
  removeSyncDirectory(trashPath)
  let previousSnapshotInTrash = false
  if (fs.existsSync(targetRunnerPath)) {
    try {
      fs.renameSync(targetRunnerPath, trashPath)
      previousSnapshotInTrash = true
    } catch (error) {
      core.debug(
        `rename of previous target to trash failed, falling back to rm: ${JSON.stringify(error)}`
      )
      fs.rmSync(targetRunnerPath, { recursive: true, force: true })
    }
  }
  try {
    fs.renameSync(stagingPath, targetRunnerPath)
  } catch (renameError) {
    // The old snapshot now sits in the trash directory while the target is
    // missing. Restore it so the next sync cannot wipe the last good copy,
    // then rethrow: the publish failed and the caller must know.
    if (previousSnapshotInTrash && !fs.existsSync(targetRunnerPath)) {
      try {
        fs.renameSync(trashPath, targetRunnerPath)
        core.warning(
          `execCpFromPod: publishing ${stagingPath} failed; the previous snapshot was restored from ${trashPath} (${errorText(renameError)})`
        )
      } catch (restoreError) {
        core.error(
          `execCpFromPod: publishing failed and restoring the previous snapshot from ${trashPath} also failed; the old copy is preserved there (${errorText(restoreError)})`
        )
      }
    }
    throw renameError
  }
  removeSyncDirectory(stagingRoot)
  removeSyncDirectory(trashPath)

  const totalElapsed = Date.now() - startedAt
  if (totalElapsed > settings.slowWarnMs) {
    core.warning(
      `execCpFromPod: syncing ${containerPath} took ${totalElapsed}ms over ${attemptsMade} attempt(s) (${totalBytes} bytes transferred, ${formatTransferRate(totalBytes, totalElapsed)} MiB/s); the exec channel looks slow`
    )
  }
}

export async function waitForJobToComplete(jobName: string): Promise<void> {
  const backOffManager = new BackOffManager()
  while (true) {
    try {
      if (await isJobSucceeded(jobName)) {
        return
      }
    } catch (error) {
      throw new Error(`job ${jobName} has failed: ${JSON.stringify(error)}`)
    }
    await backOffManager.backOff()
  }
}

export async function createDockerSecret(
  registry: Registry,
  api: k8s.CoreV1Api = k8sApi,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<k8s.V1Secret> {
  const authContent = {
    auths: {
      [registry.serverUrl || 'https://index.docker.io/v1/']: {
        username: registry.username,
        password: registry.password,
        auth: Buffer.from(`${registry.username}:${registry.password}`).toString(
          'base64'
        )
      }
    }
  }

  const runnerInstanceLabel = new RunnerInstanceLabel()

  const secretName = getSecretName()
  const secret = new k8s.V1Secret()
  secret.immutable = true
  secret.apiVersion = 'v1'
  secret.metadata = new k8s.V1ObjectMeta()
  secret.metadata.name = secretName
  secret.metadata.namespace = namespace()
  secret.metadata.labels = {
    [runnerInstanceLabel.key]: runnerInstanceLabel.value
  }
  secret.type = 'kubernetes.io/dockerconfigjson'
  secret.kind = 'Secret'
  secret.data = {
    '.dockerconfigjson': Buffer.from(JSON.stringify(authContent)).toString(
      'base64'
    )
  }

  return await createSecretIdempotently(api, secret, retryOptions)
}

export async function createSecretForEnvs(
  envs: {
    [key: string]: string
  },
  api: k8s.CoreV1Api = k8sApi,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<string> {
  const runnerInstanceLabel = new RunnerInstanceLabel()

  const secret = new k8s.V1Secret()
  const secretName = getSecretName()
  secret.immutable = true
  secret.apiVersion = 'v1'
  secret.metadata = new k8s.V1ObjectMeta()
  secret.metadata.name = secretName

  secret.metadata.labels = {
    [runnerInstanceLabel.key]: runnerInstanceLabel.value
  }
  secret.kind = 'Secret'
  secret.data = {}
  for (const [key, value] of Object.entries(envs)) {
    secret.data[key] = Buffer.from(value).toString('base64')
  }

  await createSecretIdempotently(api, secret, retryOptions)
  return secretName
}

export async function pruneSecrets(
  api: k8s.CoreV1Api = k8sApi,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<void> {
  // Cleanup runs as the last step of a job and used to be a single untimed
  // request: a transient ClusterIP/apiserver blip could hang the TCP connect
  // for ~127s (kernel SYN retries) and fail an otherwise green job. Retry with
  // a per-request timeout so each attempt opens a fresh connection instead of
  // staying pinned to a dead backend by conntrack.
  const secretList = await retryK8sApiCall(
    async () =>
      api.listNamespacedSecret({
        namespace: namespace(),
        labelSelector: new RunnerInstanceLabel().toString()
      }),
    'listNamespacedSecret(pruneSecrets)',
    retryOptions
  )
  if (!secretList.items.length) {
    return
  }

  await Promise.all(
    secretList.items.map(async secret => {
      const name = secret.metadata?.name
      if (!name) {
        return
      }
      await retryK8sApiCall(
        async () =>
          api.deleteNamespacedSecret({ name, namespace: namespace() }),
        `deleteNamespacedSecret(${name})`,
        retryOptions
      ).catch(err => {
        // The object may already be gone: either an earlier attempt timed out
        // after the server applied it, or it never existed. Neither is a
        // cleanup failure.
        if (isK8sApiNotFoundError(err)) {
          return
        }
        throw err
      })
    })
  )
}

function reasonsWithAction(
  rules: Record<string, FailureRule>,
  action: FailureRule['action']
): Set<string> {
  return new Set(
    Object.entries(rules)
      .filter(([, rule]) => rule.action === action)
      .map(([reason]) => reason)
  )
}

function ruleGraceMs(rule: FailureRule | undefined): number {
  return rule?.action === 'wait' ? Math.max(0, rule.graceSeconds) * 1000 : 0
}

export const UNRECOVERABLE_WAITING_REASONS = reasonsWithAction(
  ERROR_POLICY.waitingReasons,
  'fail'
)
export const IMAGE_PULL_WAITING_REASONS = reasonsWithAction(
  ERROR_POLICY.waitingReasons,
  'wait'
)
export const PERMANENT_IMAGE_PULL_PATTERNS: readonly RegExp[] =
  ERROR_POLICY.imagePull.permanentMessagePatterns
export const DEFAULT_IMAGE_PULL_GRACE_MS = ruleGraceMs(
  ERROR_POLICY.waitingReasons.ImagePullBackOff
)

export function getImagePullGraceMs(): number {
  const envGraceSeconds =
    process.env['ACTIONS_RUNNER_K8S_IMAGE_PULL_GRACE_SECONDS']
  if (!envGraceSeconds) {
    return DEFAULT_IMAGE_PULL_GRACE_MS
  }
  const graceSeconds = parseInt(envGraceSeconds, 10)
  if (Number.isNaN(graceSeconds) || graceSeconds < 0) {
    core.warning(
      `Image pull grace is invalid ("${envGraceSeconds}"): use an int >= 0, falling back to ${DEFAULT_IMAGE_PULL_GRACE_MS / 1000}s`
    )
    return DEFAULT_IMAGE_PULL_GRACE_MS
  }
  return graceSeconds * 1000
}

function getWaitingGraceMs(reason: string): number {
  if (
    IMAGE_PULL_WAITING_REASONS.has(reason) &&
    process.env['ACTIONS_RUNNER_K8S_IMAGE_PULL_GRACE_SECONDS']
  ) {
    return getImagePullGraceMs()
  }
  return ruleGraceMs(ERROR_POLICY.waitingReasons[reason])
}

export const UNRECOVERABLE_EVENT_REASONS = reasonsWithAction(
  ERROR_POLICY.eventReasons,
  'fail'
)
export const GRACE_EVENT_REASONS = reasonsWithAction(
  ERROR_POLICY.eventReasons,
  'wait'
)

export const DEFAULT_EVENT_GRACE_MS = ruleGraceMs(
  ERROR_POLICY.eventReasons.FailedMount
)

export function getEventGraceMs(reason = 'FailedMount'): number {
  const envGraceSeconds = process.env['ACTIONS_RUNNER_K8S_EVENT_GRACE_SECONDS']
  if (envGraceSeconds) {
    const graceSeconds = parseInt(envGraceSeconds, 10)
    if (Number.isNaN(graceSeconds) || graceSeconds < 0) {
      core.warning(
        `Event grace is invalid ("${envGraceSeconds}"): use an int >= 0, falling back to ${DEFAULT_EVENT_GRACE_MS / 1000}s`
      )
      return DEFAULT_EVENT_GRACE_MS
    }
    return graceSeconds * 1000
  }
  return ruleGraceMs(ERROR_POLICY.eventReasons[reason])
}

export const UNRECOVERABLE_TERMINATED_REASONS = reasonsWithAction(
  ERROR_POLICY.terminatedReasons,
  'fail'
)

// Maximum number of Warning events to include in a pod's failure description so
// that the GitHub Actions log is not flooded.
const MAX_DIAGNOSTIC_EVENTS = 10

// The fast-fail whitelist can be extended (not narrowed) from the environment so
// operators can add deterministic terminal reasons without a code change. This
// reuses the same env-var configuration pattern as the prepare-job timeout. When
// the variable is unset, behaviour is identical to the built-in defaults.
export function getUnrecoverableWaitingReasons(): Set<string> {
  const extra = process.env['ACTIONS_RUNNER_K8S_UNRECOVERABLE_WAITING_REASONS']
  if (!extra) {
    return UNRECOVERABLE_WAITING_REASONS
  }
  const reasons = new Set(UNRECOVERABLE_WAITING_REASONS)
  for (const reason of extra.split(',')) {
    const trimmed = reason.trim()
    if (trimmed) {
      reasons.add(trimmed)
    }
  }
  return reasons
}

// Mirrors getUnrecoverableWaitingReasons() but for pod *event* reasons. The
// env var ACTIONS_RUNNER_K8S_UNRECOVERABLE_EVENT_REASONS adds to (never removes
// from) the built-in UNRECOVERABLE_EVENT_REASONS set.
export function getUnrecoverableEventReasons(): Set<string> {
  const extra = process.env['ACTIONS_RUNNER_K8S_UNRECOVERABLE_EVENT_REASONS']
  if (!extra) {
    return UNRECOVERABLE_EVENT_REASONS
  }
  const reasons = new Set(UNRECOVERABLE_EVENT_REASONS)
  for (const reason of extra.split(',')) {
    const trimmed = reason.trim()
    if (trimmed) {
      reasons.add(trimmed)
    }
  }
  return reasons
}

export function getUnrecoverableTerminatedReasons(): Set<string> {
  const extra =
    process.env['ACTIONS_RUNNER_K8S_UNRECOVERABLE_TERMINATED_REASONS']
  if (!extra) {
    return UNRECOVERABLE_TERMINATED_REASONS
  }
  const reasons = new Set(UNRECOVERABLE_TERMINATED_REASONS)
  for (const reason of extra.split(',')) {
    const trimmed = reason.trim()
    if (trimmed) {
      reasons.add(trimmed)
    }
  }
  return reasons
}

function getWaitingReasonHint(reason: string): string {
  switch (reason) {
    case 'ImagePullBackOff':
      return [
        `  → Image pull has failed repeatedly (k8s retried with exponential backoff). Check:`,
        `    - Image name and tag are correct and exist in the registry`,
        `    - If private registry: imagePullSecret is configured and credentials are valid`,
        `    - Network connectivity from the node to the registry (DNS, firewall, proxy, TLS)`,
        `    Run: kubectl describe pod <pod> | grep -A10 "Events"`
      ].join('\n')
    case 'ErrImagePull':
      return [
        `  → Image pull failed and did not recover within the grace period. Check:`,
        `    - Image name and tag are correct and exist in the registry`,
        `    - If private registry: imagePullSecret is configured and credentials are valid`,
        `    - Network connectivity from the node to the registry (DNS, firewall, proxy, TLS)`,
        `    Run: kubectl describe pod <pod> | grep -A10 "Events"`
      ].join('\n')
    case 'InvalidImageName':
      return `  → Image name is malformed. Check the workflow/job container image configuration.`
    case 'CreateContainerConfigError':
      return `  → Container config is invalid. Check env vars, resource limits, and securityContext in the job spec.`
    default:
      return `  → Check pod events with: kubectl describe pod <pod>`
  }
}

export function getContainerErrors(pod: k8s.V1Pod): string[] {
  const errors: string[] = []
  const unrecoverableReasons = getUnrecoverableWaitingReasons()
  const allStatuses = [
    ...(pod.status?.initContainerStatuses ?? []),
    ...(pod.status?.containerStatuses ?? [])
  ]
  for (const cs of allStatuses) {
    const waiting = cs.state?.waiting
    if (waiting?.reason && unrecoverableReasons.has(waiting.reason)) {
      const reason = `  ✗ container "${cs.name}": ${waiting.reason}`
      const detail = waiting.message ? `\n    ${waiting.message}` : ''
      const hint = `\n${getWaitingReasonHint(waiting.reason)}`
      errors.push(`${reason}${detail}${hint}`)
    }
  }
  return errors
}

function findWaitingContainer(
  pod: k8s.V1Pod,
  name: string
): k8s.V1ContainerStatus | undefined {
  return [
    ...(pod.status?.initContainerStatuses ?? []),
    ...(pod.status?.containerStatuses ?? [])
  ].find(cs => cs.name === name)
}

// Tracks, per container, the first time it was observed in an image-pull-failure
// waiting state (ImagePullBackOff / ErrImagePull) and reports an error for any
// container whose failure has either (a) persisted continuously beyond graceMs,
// or (b) a waiting message matching PERMANENT_IMAGE_PULL_PATTERNS. Containers
// that recover (leave the image-pull-failure state) have their tracking entry
// cleared, so a later pull failure starts a fresh grace window. `firstSeen` is
// mutated in place and must be owned by the caller (one per waitForPodPhases
// loop). `now` is injected for testability.
export function evaluateImagePullFailures(
  pod: k8s.V1Pod,
  firstSeen: Map<string, number>,
  graceMs: number | undefined,
  now: number
): string[] {
  const allStatuses = [
    ...(pod.status?.initContainerStatuses ?? []),
    ...(pod.status?.containerStatuses ?? [])
  ]
  const errors: string[] = []
  const currentlyFailing = new Set<string>()
  for (const cs of allStatuses) {
    const waiting = cs.state?.waiting
    if (!waiting?.reason || !IMAGE_PULL_WAITING_REASONS.has(waiting.reason)) {
      continue
    }
    currentlyFailing.add(cs.name)
    if (!firstSeen.has(cs.name)) {
      firstSeen.set(cs.name, now)
    }
    const startedAt = firstSeen.get(cs.name) as number
    const message = waiting.message ?? ''
    const permanent = PERMANENT_IMAGE_PULL_PATTERNS.some(p => p.test(message))
    const effectiveGraceMs = graceMs ?? getWaitingGraceMs(waiting.reason)
    const elapsed = now - startedAt
    if (!permanent && elapsed < effectiveGraceMs) {
      continue
    }
    const qualifier = permanent
      ? '(permanent image error)'
      : `(image pull failed for over ${Math.round(effectiveGraceMs / 1000)}s)`
    const reason = `  ✗ container "${cs.name}": ${waiting.reason} ${qualifier}`
    const detail = message ? `\n    ${message}` : ''
    const hint = `\n${getWaitingReasonHint(waiting.reason)}`
    errors.push(`${reason}${detail}${hint}`)
  }
  // Drop tracking for containers no longer in an image-pull-failure state so a
  // later failure gets a fresh grace window.
  for (const name of Array.from(firstSeen.keys())) {
    if (!currentlyFailing.has(name)) {
      firstSeen.delete(name)
    }
  }
  return errors
}

// kubelet emits a Normal "Pulling" event whenever it (re)starts an image pull
// attempt, and pull-related Warning events when an attempt fails or kubelet
// enters backoff. The container waiting reason cannot distinguish a retry that
// is actively pulling from one that is merely waiting out its backoff (both
// report ImagePullBackOff), so these events are the only reliable signal that a
// pull is currently in flight.
const IMAGE_PULL_STARTED_EVENT_REASON =
  ERROR_POLICY.imagePull.startedEventReason
const IMAGE_PULL_FAILED_EVENT_REASONS = new Set(
  ERROR_POLICY.imagePull.failedEventReasons
)

function eventTimestampMs(event: k8s.CoreV1Event): number {
  let newest = 0
  for (const value of [
    event.lastTimestamp,
    event.eventTime,
    event.firstTimestamp,
    event.series?.lastObservedTime
  ]) {
    // eventTime / lastObservedTime are V1MicroTime, i.e. Date subclasses too.
    if (value instanceof Date && value.getTime() > newest) {
      newest = value.getTime()
    }
  }
  return newest
}

function eventFirstTimestampMs(event: k8s.CoreV1Event): number {
  let earliest = 0
  for (const value of [event.firstTimestamp, event.eventTime]) {
    if (value instanceof Date && value.getTime() > 0) {
      const ms = value.getTime()
      if (earliest === 0 || ms < earliest) {
        earliest = ms
      }
    }
  }
  return earliest
}

// Maps an event's involvedObject.fieldPath (e.g. "spec.containers{job}") back
// to the container name. Pod-level events have no fieldPath and are ignored.
function containerNameFromFieldPath(fieldPath?: string): string | undefined {
  const match = fieldPath?.match(
    /^spec\.(?:initContainers|containers)\{([^}]+)\}$/
  )
  return match?.[1]
}

// Returns the set of containers whose latest image pull attempt started after
// their latest pull failure, i.e. a retry is currently in flight. Best-effort:
// when events cannot be listed (e.g. the optional 'events' RBAC permission is
// missing) it returns an empty set so callers keep the plain grace window.
export async function getContainersWithImagePullInProgress(
  podName: string
): Promise<Set<string>> {
  let items: k8s.CoreV1Event[]
  try {
    const result = await k8sApi.listNamespacedEvent({
      namespace: namespace(),
      fieldSelector: `involvedObject.name=${podName}`
    })
    items = result.items
  } catch (err) {
    core.debug(
      `Could not list events for pod ${podName} during image pull grace check: ${
        err instanceof Error ? err.message : String(err)
      }`
    )
    return new Set()
  }

  const lastStart = new Map<string, number>()
  const lastFailure = new Map<string, number>()
  for (const event of items) {
    const name = containerNameFromFieldPath(event.involvedObject?.fieldPath)
    const reason = event.reason
    if (!name || !reason) {
      continue
    }
    const started = reason === IMAGE_PULL_STARTED_EVENT_REASON
    if (!started && !IMAGE_PULL_FAILED_EVENT_REASONS.has(reason)) {
      continue
    }
    const timestamp = eventTimestampMs(event)
    if (!timestamp) {
      continue
    }
    const target = started ? lastStart : lastFailure
    target.set(name, Math.max(target.get(name) ?? 0, timestamp))
  }

  const inProgress = new Set<string>()
  for (const [name, startedAt] of Array.from(lastStart.entries())) {
    if (startedAt > (lastFailure.get(name) ?? 0)) {
      inProgress.add(name)
    }
  }
  return inProgress
}

export function getTerminatedReasonHint(
  reason: string,
  exitCode: number | undefined
): string {
  if (reason === 'OOMKilled') {
    return `  → Container exceeded its memory limit and was killed by the OOM killer.\n    Increase the memory limit in the job spec or reduce memory usage in the script.`
  }
  if (reason === 'FailedPostStartHookError') {
    return `  → The postStart lifecycle hook failed. Check the hook command and its exit code.`
  }
  if (reason === 'Error') {
    switch (exitCode) {
      case 137:
        return `  → Exit code 137: process was killed (SIGKILL). Likely OOM or forceful termination.\n    Check memory usage and resource limits.`
      case 139:
        return `  → Exit code 139: segmentation fault (SIGSEGV). The process crashed due to a memory access error.`
      case 126:
        return `  → Exit code 126: permission denied. The script or binary is not executable.\n    Check file permissions inside the container image.`
      case 127:
        return `  → Exit code 127: command not found. The script or binary does not exist in the container.\n    Check the image contents and the command/entrypoint configuration.`
      default:
        return `  → Script or process exited with a non-zero code (${exitCode ?? 'unknown'}).\n    Check the step output above for error messages.\n    Common causes: script logic errors, missing dependencies, unhandled exceptions.`
    }
  }
  return `  → Check pod logs with: kubectl logs <pod> -c ${reason}`
}

export function getContainerTerminatedErrors(pod: k8s.V1Pod): string[] {
  const errors: string[] = []
  const unrecoverableReasons = getUnrecoverableTerminatedReasons()
  const allStatuses = [
    ...(pod.status?.initContainerStatuses ?? []),
    ...(pod.status?.containerStatuses ?? [])
  ]
  for (const cs of allStatuses) {
    const terminated = cs.state?.terminated
    if (terminated?.reason && unrecoverableReasons.has(terminated.reason)) {
      const reason = `  ✗ container "${cs.name}": ${terminated.reason} (exit code ${terminated.exitCode})`
      const detail = terminated.message ? `\n    ${terminated.message}` : ''
      const hint = `\n${getTerminatedReasonHint(terminated.reason, terminated.exitCode)}`
      errors.push(`${reason}${detail}${hint}`)
    }
  }
  return errors
}

function getEventReasonHint(reason: string): string {
  switch (reason) {
    case 'FailedMount':
      return [
        `  → A volume could not be mounted. Check:`,
        `    - PVC is bound (kubectl get pvc)`,
        `    - Secret/ConfigMap referenced in the volume exists`,
        `    - hostPath directories exist on the scheduled node`
      ].join('\n')
    case 'FailedBinding':
      return [
        `  → A PVC could not be bound to a PV. Check:`,
        `    - StorageClass exists and has a provisioner`,
        `    - Sufficient capacity is available`,
        `    - Access mode (ReadWriteOnce/ReadWriteMany) matches available PVs`
      ].join('\n')
    default:
      return `  → Check pod events with: kubectl describe pod <pod>`
  }
}

export interface EventGraceContext {
  firstSeen: Map<string, number>
  getGraceMs: (reason: string) => number
  now: number
}

// Inspects pod Warning events; immediate reasons fail now, grace reasons only
// after persisting past their grace window. Best-effort when events are unreadable.
export async function getPodEventErrors(
  podName: string,
  grace?: EventGraceContext
): Promise<string[]> {
  const unrecoverableReasons = getUnrecoverableEventReasons()
  if (unrecoverableReasons.size === 0 && GRACE_EVENT_REASONS.size === 0) {
    return []
  }

  let items: k8s.CoreV1Event[]
  try {
    const result = await k8sApi.listNamespacedEvent({
      namespace: namespace(),
      fieldSelector: `involvedObject.name=${podName}`
    })
    items = result.items
  } catch (err) {
    core.debug(
      `Could not list events for pod ${podName} during fast-fail check: ${
        err instanceof Error ? err.message : String(err)
      }`
    )
    return []
  }

  const errors: string[] = []
  const seenGraceReasons = new Set<string>()
  // Aggregate all events of a reason so the grace window follows the event's
  // own first/last timestamps rather than stale events left after recovery.
  const grouped = new Map<
    string,
    {
      event: k8s.CoreV1Event
      immediate: boolean
      firstTs: number
      lastTs: number
    }
  >()
  for (const e of items) {
    if (e.type !== 'Warning' || !e.reason) {
      continue
    }
    const isImmediate = unrecoverableReasons.has(e.reason)
    const isGrace = GRACE_EVENT_REASONS.has(e.reason)
    if (!isImmediate && !isGrace) {
      continue
    }
    const firstTs = eventFirstTimestampMs(e)
    const lastTs = eventTimestampMs(e)
    const existing = grouped.get(e.reason)
    if (!existing) {
      grouped.set(e.reason, {
        event: e,
        immediate: isImmediate,
        firstTs,
        lastTs
      })
    } else {
      if (
        firstTs > 0 &&
        (existing.firstTs === 0 || firstTs < existing.firstTs)
      ) {
        existing.firstTs = firstTs
      }
      if (lastTs > existing.lastTs) {
        existing.lastTs = lastTs
      }
    }
  }

  for (const [reason, g] of Array.from(grouped.entries())) {
    const e = g.event
    const isGrace = !g.immediate
    let graceMs = 0
    if (isGrace) {
      if (!grace) {
        continue
      }
      seenGraceReasons.add(reason)
      graceMs = grace.getGraceMs(reason)
      if (graceMs > 0) {
        const startedAt = g.firstTs > 0 ? g.firstTs : g.lastTs
        if (startedAt > 0) {
          grace.firstSeen.delete(reason)
          if (g.lastTs - startedAt < graceMs) {
            continue
          }
        } else {
          if (!grace.firstSeen.has(reason)) {
            grace.firstSeen.set(reason, grace.now)
          }
          const observedAt = grace.firstSeen.get(reason) as number
          if (grace.now - observedAt < graceMs) {
            continue
          }
        }
      }
    }
    const count = e.count && e.count > 1 ? ` (x${e.count})` : ''
    const qualifier =
      isGrace && grace && graceMs > 0
        ? ` (persisted for over ${Math.round(graceMs / 1000)}s)`
        : ''
    const label = `  ✗ event: ${reason}${count}${qualifier}`
    const detail = e.message ? `\n    ${e.message}` : ''
    const hint = getEventReasonHint(reason)
    errors.push(`${label}${detail}\n${hint}`)
  }
  if (grace) {
    for (const reason of Array.from(grace.firstSeen.keys())) {
      if (!seenGraceReasons.has(reason)) {
        grace.firstSeen.delete(reason)
      }
    }
  }
  return errors
}

// describePodFailure aggregates everything that might explain why a pod is not
// healthy into a single human-readable string. It makes NO success/failure
// judgement of its own (a terminated exitCode=0 container is just reported as
// such) -- callers decide what is "bad". It never throws: if it cannot read the
// pod or list events it returns/embeds a best-effort note instead, so it is safe
// to call from any error path.
export async function describePodFailure(podName: string): Promise<string> {
  let pod: k8s.V1Pod
  try {
    pod = await readPod(podName)
  } catch (err) {
    return `Could not read pod ${podName} for diagnostics: ${
      err instanceof Error ? err.message : String(err)
    }`
  }

  const sections: string[] = []
  const status = pod.status

  // --- Pod-level status ---
  const podLines: string[] = []
  const phaseLabel = status?.phase
    ? `${status.phase}${status.reason ? ` (${status.reason})` : ''}`
    : 'Unknown'
  podLines.push(`Pod status: ${phaseLabel}`)
  if (status?.message) {
    podLines.push(`  ${status.message}`)
  }

  // Surface conditions that are False (e.g. PodScheduled=False from FailedScheduling)
  for (const cond of status?.conditions ?? []) {
    if (cond.status === 'False') {
      const reason = cond.reason ? ` (${cond.reason})` : ''
      const msg = cond.message ? `: ${cond.message}` : ''
      podLines.push(`  ✗ ${cond.type}=False${reason}${msg}`)
    }
  }
  sections.push(podLines.join('\n'))

  // --- Container-level status (non-zero exits and non-unrecoverable waits) ---
  const unrecoverableReasons = getUnrecoverableWaitingReasons()
  const allStatuses = [
    ...(status?.initContainerStatuses ?? []),
    ...(status?.containerStatuses ?? [])
  ]
  const containerLines: string[] = []
  for (const cs of allStatuses) {
    const waiting = cs.state?.waiting
    if (waiting?.reason) {
      // Skip reasons already surfaced by getContainerErrors() or the image-pull
      // grace fast-fail to avoid printing the same error twice.
      if (
        !unrecoverableReasons.has(waiting.reason) &&
        !IMAGE_PULL_WAITING_REASONS.has(waiting.reason)
      ) {
        const msg = waiting.message ? `\n    ${waiting.message}` : ''
        containerLines.push(
          `  ✗ container "${cs.name}" waiting: ${waiting.reason}${msg}`
        )
      }
    }
    const terminated = cs.state?.terminated
    // Only surface non-zero exits; exit 0 (e.g. fs-init Completed) is noise.
    if (terminated && terminated.exitCode !== 0) {
      const reason = terminated.reason ?? 'Unknown'
      const msg = terminated.message ? `\n    ${terminated.message}` : ''
      containerLines.push(
        `  ✗ container "${cs.name}" terminated: ${reason} (exit code ${terminated.exitCode})${msg}`
      )
    }
  }
  if (containerLines.length) {
    sections.push(`Container details:\n${containerLines.join('\n')}`)
  }

  // --- Warning events ---
  const eventLines = await describePodWarningEvents(podName)
  if (eventLines.length) {
    sections.push(`Recent warning events:\n${eventLines.join('\n')}`)
  }

  if (!sections.length) {
    return `No additional diagnostic information available for pod ${podName}`
  }
  return sections.join('\n\n')
}

// Reads the most recent Warning events for a pod. Best-effort: listing events
// requires the optional "events" get/list permission, so any error (including
// RBAC Forbidden) is swallowed and an empty list is returned.
async function describePodWarningEvents(podName: string): Promise<string[]> {
  let items: k8s.CoreV1Event[]
  try {
    const result = await k8sApi.listNamespacedEvent({
      namespace: namespace(),
      fieldSelector: `involvedObject.name=${podName}`
    })
    items = result.items
  } catch (err) {
    core.debug(
      `Could not list events for pod ${podName} (the 'events' permission may be missing): ${
        err instanceof Error ? err.message : String(err)
      }`
    )
    return []
  }

  const warnings = items.filter(e => e.type === 'Warning')
  if (!warnings.length) {
    return []
  }

  const eventTime = (e: k8s.CoreV1Event): number => {
    const t = e.lastTimestamp ?? e.eventTime ?? e.firstTimestamp
    return t ? new Date(t).getTime() : 0
  }
  warnings.sort((a, b) => eventTime(a) - eventTime(b))

  const recent = warnings.slice(-MAX_DIAGNOSTIC_EVENTS)
  const lines = recent.map(e => {
    const count = e.count && e.count > 1 ? ` (x${e.count})` : ''
    return `  [${e.reason ?? 'Warning'}]${count} ${e.message ?? ''}`.trimEnd()
  })
  if (warnings.length > recent.length) {
    lines.unshift(
      `  (showing ${recent.length} of ${warnings.length} warning events)`
    )
  }
  return lines
}

// Inspects the pod's status.conditions for scheduling failures. FailedScheduling
// is intentionally excluded from fast-fail detection (see UNRECOVERABLE_EVENT_REASONS
// comment) — scheduling failures are transient resource waits that should queue
// until the timeout, not terminate early. This function always returns [] as a
// result, but is kept so checkUnrecoverableErrors compiles and the dedup logic
// remains intact for future use.
// eslint-disable-next-line @typescript-eslint/no-unused-vars -- signature kept for callers; always returns []
export function getPodConditionErrors(_pod: k8s.V1Pod): string[] {
  return []
}

// Aggregates the three independent error-detection sources (container waiting
// reasons, pod Warning events, and pod conditions) into a single list, applying
// the cross-source deduplication rule (FailedScheduling event + Unschedulable
// condition = same failure, report once). Returns [] when no unrecoverable
// error is detected. The caller decides what to do with the list -- typically
// attach describePodFailure diagnostics and throw.
export async function checkUnrecoverableErrors(
  pod: k8s.V1Pod,
  podName: string,
  eventGrace?: EventGraceContext
): Promise<string[]> {
  // Deterministic terminal errors on a container (e.g. ImagePullBackOff).
  const containerErrors = getContainerErrors(pod)
  // Terminated container errors (e.g. OOMKilled, non-zero exit) with hints.
  const terminatedErrors = getContainerTerminatedErrors(pod)
  // Best-effort: returns [] when the optional events RBAC permission is absent.
  const eventErrors = await getPodEventErrors(podName, eventGrace)
  // Conditions are set near-instantly by the scheduler while events may take
  // a few extra seconds to propagate, so always run the check. Deduplicate
  // against events so the same FailedScheduling isn't printed twice.
  const conditionErrors = getPodConditionErrors(pod).filter(
    c =>
      !eventErrors.some(
        e => e.includes('FailedScheduling') && c.includes('Unschedulable')
      )
  )
  return [
    ...containerErrors,
    ...terminatedErrors,
    ...eventErrors,
    ...conditionErrors
  ]
}

export async function waitForPodPhases(
  podName: string,
  awaitingPhases: Set<PodPhase>,
  backOffPhases: Set<PodPhase>,
  maxTimeSeconds = DEFAULT_WAIT_FOR_POD_TIME_SECONDS
): Promise<void> {
  const backOffManager = new BackOffManager(maxTimeSeconds)
  // Per-container first-observation timestamps for the image-pull grace window
  // (see evaluateImagePullFailures). Mutated in place across poll iterations.
  const imagePullFirstSeen = new Map<string, number>()
  const eventGraceFirstSeen = new Map<string, number>()
  let phase: PodPhase = PodPhase.UNKNOWN
  while (true) {
    let pod: k8s.V1Pod
    try {
      pod = await readPod(podName)
    } catch (err) {
      // Transient API error (network blip, API server busy): log and back off
      // rather than crashing the loop. The timeout will eventually fire if the
      // pod stays permanently unreadable (e.g. RBAC issue).
      core.warning(
        `[waitForPodPhases] Could not read pod ${podName}, will retry after backoff: ${
          err instanceof Error ? err.message : String(err)
        }`
      )
      try {
        await backOffManager.backOff()
      } catch {
        throw new Error(
          `Pod ${podName} timed out after ${maxTimeSeconds}s (pod read failed: ${
            err instanceof Error ? err.message : String(err)
          })\n${'-'.repeat(60)}\n(pod was unreadable; no further diagnostics available)`
        )
      }
      continue
    }
    phase = parsePodPhase(pod)
    if (awaitingPhases.has(phase)) {
      return
    }

    // The pod reached a phase we are not willing to keep waiting on
    // (a terminal/unhealthy phase). First check for unrecoverable
    // container-level errors (e.g. OOMKilled, non-zero exit) so they are
    // reported with actionable hints. Fall back to the generic "is unhealthy"
    // message when no specific error is found.
    if (!backOffPhases.has(phase)) {
      // The pod already stopped; surface grace-limited event reasons as hints.
      const errors = await checkUnrecoverableErrors(pod, podName, {
        firstSeen: new Map(),
        getGraceMs: () => 0,
        now: Date.now()
      })
      const details = await describePodFailure(podName)
      if (errors.length > 0) {
        throw new Error(
          `Pod ${podName} has unrecoverable errors:\n${errors.join('\n')}\n${'-'.repeat(60)}\n${details}`
        )
      }
      throw new Error(
        `Pod ${podName} is unhealthy (phase: ${phase})\n${'-'.repeat(60)}\n${details}`
      )
    }

    // Still in a back-off phase, but a deterministic unrecoverable error was
    // detected (container / event / condition) OR an image-pull failure has
    // persisted past its grace period / matched a permanent pattern. Fail fast
    // with diagnostics instead of waiting out the full timeout.
    const now = Date.now()
    let imagePullErrors = evaluateImagePullFailures(
      pod,
      imagePullFirstSeen,
      undefined,
      now
    )
    if (imagePullErrors.length > 0) {
      // A retry that is actively pulling looks exactly like one waiting out its
      // backoff (both report ImagePullBackOff). Before failing, restart the
      // grace window for every container whose latest pull attempt started
      // after its latest failure: the transfer may still be making progress,
      // and killing the job would abort a large image that is already being
      // pulled. The overall prepare-job timeout still bounds how long this can
      // go on.
      const inProgress = await getContainersWithImagePullInProgress(podName)
      let resumed = false
      for (const name of Array.from(inProgress)) {
        const startedAt = imagePullFirstSeen.get(name)
        const waiting = findWaitingContainer(pod, name)?.state?.waiting
        const graceMs = getWaitingGraceMs(waiting?.reason ?? 'ImagePullBackOff')
        if (startedAt !== undefined && now - startedAt >= graceMs) {
          imagePullFirstSeen.set(name, now)
          resumed = true
        }
      }
      if (resumed) {
        imagePullErrors = evaluateImagePullFailures(
          pod,
          imagePullFirstSeen,
          undefined,
          now
        )
      }
    }
    const errors = await checkUnrecoverableErrors(pod, podName, {
      firstSeen: eventGraceFirstSeen,
      getGraceMs: getEventGraceMs,
      now
    })
    const allErrors = [...imagePullErrors, ...errors]
    if (allErrors.length > 0) {
      const details = await describePodFailure(podName)
      throw new Error(
        `Pod ${podName} has unrecoverable errors:\n${allErrors.join('\n')}\n${'-'.repeat(60)}\n${details}`
      )
    }

    try {
      await backOffManager.backOff()
    } catch {
      // BackOffManager throws "backoff timeout" when maxTimeSeconds is exceeded.
      // Don't surface that bare message: collect diagnostics first so the user
      // can see WHY the pod never became ready.
      const details = await describePodFailure(podName)
      throw new Error(
        `Pod ${podName} timed out after ${maxTimeSeconds}s (phase: ${phase})\n${'-'.repeat(60)}\n${details}`
      )
    }
  }
}

export function getPrepareJobTimeoutSeconds(): number {
  const envTimeoutSeconds =
    process.env['ACTIONS_RUNNER_PREPARE_JOB_TIMEOUT_SECONDS']

  if (!envTimeoutSeconds) {
    return DEFAULT_WAIT_FOR_POD_TIME_SECONDS
  }

  const timeoutSeconds = parseInt(envTimeoutSeconds, 10)
  if (!timeoutSeconds || timeoutSeconds <= 0) {
    core.warning(
      `Prepare job timeout is invalid ("${timeoutSeconds}"): use an int > 0`
    )
    return DEFAULT_WAIT_FOR_POD_TIME_SECONDS
  }

  return timeoutSeconds
}

async function readPod(podName: string): Promise<k8s.V1Pod> {
  return await k8sApi.readNamespacedPod({
    name: podName,
    namespace: namespace()
  })
}

const podPhaseLookup = new Set<string>([
  PodPhase.PENDING,
  PodPhase.RUNNING,
  PodPhase.SUCCEEDED,
  PodPhase.FAILED,
  PodPhase.UNKNOWN
])

export function parsePodPhase(pod: k8s.V1Pod): PodPhase {
  if (!pod.status?.phase || !podPhaseLookup.has(pod.status.phase)) {
    return PodPhase.UNKNOWN
  }
  return pod.status.phase as PodPhase
}

async function isJobSucceeded(name: string): Promise<boolean> {
  const job = await k8sBatchV1Api.readNamespacedJob({
    name,
    namespace: namespace()
  })
  if (job.status?.failed) {
    throw new Error(`job ${name} has failed`)
  }
  return !!job.status?.succeeded
}

export async function getPodLogs(
  podName: string,
  containerName: string
): Promise<void> {
  const log = new k8s.Log(kc)
  const logStream = new stream.PassThrough()
  logStream.on('data', chunk => {
    // use write rather than console.log to prevent double line feed
    process.stdout.write(chunk)
  })

  logStream.on('error', err => {
    process.stderr.write(err.message)
  })

  await log.log(namespace(), podName, containerName, logStream, {
    follow: true,
    pretty: false,
    timestamps: false
  })
  await new Promise(resolve => logStream.on('end', () => resolve(null)))
}

export async function prunePods(
  api: k8s.CoreV1Api = k8sApi,
  retryOptions: RetryK8sApiCallOptions = BLACKHOLE_RETRY_OPTIONS
): Promise<void> {
  // Same rationale as pruneSecrets: cleanup must not turn a transient API blip
  // into a failed job. Each retry is a new connection, and the per-request
  // timeout prevents hanging on a conntrack entry pinned to a dead backend.
  const podList = await retryK8sApiCall(
    async () =>
      api.listNamespacedPod({
        namespace: namespace(),
        labelSelector: new RunnerInstanceLabel().toString()
      }),
    'listNamespacedPod(prunePods)',
    retryOptions
  )
  if (!podList.items.length) {
    return
  }

  await Promise.all(
    podList.items.map(async pod => {
      const name = pod.metadata?.name
      if (!name) {
        return
      }
      await retryK8sApiCall(
        async () =>
          api.deleteNamespacedPod({
            name,
            namespace: namespace(),
            gracePeriodSeconds: 0
          }),
        `deleteNamespacedPod(${name})`,
        retryOptions
      ).catch(err => {
        // Same as pruneSecrets: a pod that is already gone is a successful
        // cleanup, not an error.
        if (isK8sApiNotFoundError(err)) {
          return
        }
        throw err
      })
    })
  )
}

export async function getPodStatus(
  name: string
): Promise<k8s.V1PodStatus | undefined> {
  const pod = await k8sApi.readNamespacedPod({
    name,
    namespace: namespace()
  })
  return pod.status
}

export async function isAuthPermissionsOK(): Promise<boolean> {
  const asyncs: Promise<k8s.V1SelfSubjectAccessReview>[] = []
  for (const resource of requiredPermissions) {
    for (const verb of resource.verbs) {
      // A fresh SAR per request: reusing a single mutable instance would let a
      // retry re-submit the body of whichever verb the outer loop reached last.
      const sar = new k8s.V1SelfSubjectAccessReview()
      sar.spec = new k8s.V1SelfSubjectAccessReviewSpec()
      sar.spec.resourceAttributes = new k8s.V1ResourceAttributes()
      sar.spec.resourceAttributes.verb = verb
      sar.spec.resourceAttributes.namespace = namespace()
      sar.spec.resourceAttributes.group = resource.group
      sar.spec.resourceAttributes.resource = resource.resource
      sar.spec.resourceAttributes.subresource = resource.subresource
      asyncs.push(
        retryK8sApiCall(
          async () =>
            k8sAuthorizationV1Api.createSelfSubjectAccessReview({ body: sar }),
          `createSelfSubjectAccessReview(${resource.resource}${
            resource.subresource ? '/' + resource.subresource : ''
          },${verb})`
        )
      )
    }
  }
  const responses = await Promise.all(asyncs)
  return responses.every(resp => resp.status?.allowed)
}

export async function isPodContainerAlpine(
  podName: string,
  containerName: string
): Promise<boolean> {
  let isAlpine = true
  try {
    await execPodStep(
      [
        'sh',
        '-c',
        `'[ $(cat /etc/*release* | grep -i -e "^ID=*alpine*" -c) != 0 ] || exit 1'`
      ],
      podName,
      containerName
    )
  } catch {
    isAlpine = false
  }

  return isAlpine
}

export function namespace(): string {
  if (process.env['ACTIONS_RUNNER_KUBERNETES_NAMESPACE']) {
    return process.env['ACTIONS_RUNNER_KUBERNETES_NAMESPACE']
  }

  const context = kc.getContexts().find(ctx => ctx.namespace)
  if (context?.namespace) {
    return context.namespace
  }

  // When running in-cluster the kubeconfig context has no namespace field;
  // read it from the mounted ServiceAccount file instead.
  const saNamespaceFile =
    '/var/run/secrets/kubernetes.io/serviceaccount/namespace'
  try {
    const ns = fs.readFileSync(saNamespaceFile, 'utf8').trim()
    if (ns) {
      return ns
    }
  } catch {
    // not running in-cluster, fall through to error
  }

  throw new Error(
    'Failed to determine namespace. Set the ACTIONS_RUNNER_KUBERNETES_NAMESPACE environment variable or ensure the kubeconfig context includes a namespace.'
  )
}

class BackOffManager {
  private backOffSeconds = 1
  totalTime = 0
  constructor(private throwAfterSeconds?: number) {
    if (!throwAfterSeconds || throwAfterSeconds < 0) {
      this.throwAfterSeconds = undefined
    }
  }

  async backOff(): Promise<void> {
    await new Promise(resolve =>
      setTimeout(resolve, this.backOffSeconds * 1000)
    )
    this.totalTime += this.backOffSeconds
    if (this.throwAfterSeconds && this.throwAfterSeconds < this.totalTime) {
      throw new Error('backoff timeout')
    }
    if (this.backOffSeconds < 20) {
      this.backOffSeconds *= 2
    }
    if (this.backOffSeconds > 20) {
      this.backOffSeconds = 20
    }
  }
}

export function containerPorts(
  container: ContainerInfo
): k8s.V1ContainerPort[] {
  const ports: k8s.V1ContainerPort[] = []
  if (!container.portMappings?.length) {
    return ports
  }
  for (const portDefinition of container.portMappings) {
    const portProtoSplit = portDefinition.split('/')
    if (portProtoSplit.length > 2) {
      throw new Error(`Unexpected port format: ${portDefinition}`)
    }

    const port = new k8s.V1ContainerPort()
    port.protocol =
      portProtoSplit.length === 2 ? portProtoSplit[1].toUpperCase() : 'TCP'

    const portSplit = portProtoSplit[0].split(':')
    if (portSplit.length > 2) {
      throw new Error('ports should have at most one ":" separator')
    }

    const parsePort = (p: string): number => {
      const num = Number(p)
      if (!Number.isInteger(num) || num < 1 || num > 65535) {
        throw new Error(`invalid container port: ${p}`)
      }
      return num
    }

    if (portSplit.length === 1) {
      port.containerPort = parsePort(portSplit[0])
    } else {
      port.hostPort = parsePort(portSplit[0])
      port.containerPort = parsePort(portSplit[1])
    }

    ports.push(port)
  }
  return ports
}

export async function getPodByName(name): Promise<k8s.V1Pod> {
  return await k8sApi.readNamespacedPod({
    name,
    namespace: namespace()
  })
}
