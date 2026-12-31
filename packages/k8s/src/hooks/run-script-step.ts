import * as fs from 'fs'
import * as core from '@actions/core'
import { RunScriptStepArgs } from 'hooklib'
import {
  execCpFromPod,
  execCpToPod,
  execPodStep,
  execPodStepWithOutput
} from '../k8s'
import { writeRunScript } from '../k8s/utils'
import { recordStepOutcome } from '../metrics'
import { JOB_CONTAINER_NAME } from './constants'
import { dirname } from 'path'
import * as shlex from 'shlex'

function formatScriptError(exitCode: number, tailOutput: string): string {
  const sep = '-'.repeat(60)
  const errors = [
    `  ✗ exit code: ${exitCode}`,
    `  → your script exited with a non-zero code; please check your script for errors`
  ]
  const sections: string[] = []
  if (tailOutput) {
    const outputLines = tailOutput
      .split('\n')
      .map(l => `  ${l}`)
      .join('\n')
    sections.push(`Last output:\n${outputLines}`)
  }
  let result = `failed to run script step:\n${errors.join('\n')}`
  if (sections.length) result += `\n${sep}\n${sections.join('\n')}`
  return result
}

export async function runScriptStep(
  args: RunScriptStepArgs,
  state
): Promise<void> {
  // Validate that pod was created successfully (prepareJob succeeded)
  if (!state?.jobPod) {
    throw new Error(
      'jobPod must be set - ensure prepareJob completed successfully before running script steps'
    )
  }

  // Write the entrypoint first. This will be later coppied to the workflow pod
  const { entryPoint, entryPointArgs, environmentVariables } = args
  const { containerPath, runnerPath } = writeRunScript(
    args.workingDirectory,
    entryPoint,
    entryPointArgs,
    args.prependPath,
    environmentVariables
  )

  const workdir = dirname(process.env.RUNNER_WORKSPACE as string)
  const containerTemp = '/__w/_temp'
  const runnerTemp = `${workdir}/_temp`
  // /__w/_temp is synced back and forth around every step. Clean the pod
  // copy before extracting so files deleted or never present on the runner
  // side cannot linger in the pod and break every later listing check.
  await execCpToPod(state.jobPod, runnerTemp, containerTemp, {
    cleanDestination: true
  })

  // Copy GitHub directories from temp to /github
  const setupCommands = [
    'mkdir -p /github',
    'cp -r /__w/_temp/_github_home /github/home',
    'cp -r /__w/_temp/_github_workflow /github/workflow'
  ]

  try {
    await execPodStep(
      ['sh', '-c', shlex.quote(setupCommands.join(' && '))],
      state.jobPod,
      JOB_CONTAINER_NAME
    )
  } catch (err) {
    core.debug(`Failed to copy GitHub directories: ${JSON.stringify(err)}`)
  }

  // Execute the entrypoint script
  args.entryPoint = 'sh'
  args.entryPointArgs = ['-e', containerPath]
  try {
    const { code, output } = await execPodStepWithOutput(
      [args.entryPoint, ...args.entryPointArgs],
      state.jobPod,
      JOB_CONTAINER_NAME
    )
    // Script steps do not read the container's terminated state; the exit
    // code alone decides the reason label.
    recordStepOutcome('script', code)
    if (code !== 0) {
      throw new Error(formatScriptError(code, output))
    }
  } catch (err) {
    core.debug(`execPodStep failed: ${JSON.stringify(err)}`)
    if (
      err instanceof Error &&
      err.message.startsWith('failed to run script step')
    ) {
      throw err
    }
    const message = (err as any)?.response?.body?.message || err
    throw new Error(`failed to run script step: ${message}`)
  } finally {
    try {
      fs.rmSync(runnerPath, { force: true })
    } catch (removeErr) {
      core.debug(`Failed to remove file ${runnerPath}: ${removeErr}`)
    }
  }

  try {
    core.debug(
      `Copying from job pod '${state.jobPod}' ${containerTemp} to ${runnerTemp}`
    )
    await execCpFromPod(state.jobPod, containerTemp, workdir)
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    core.warning(`Failed to copy _temp from pod: ${message}`)
    // Surface the failure as a readable hook error instead of letting the
    // transfer error escape as an uncaught exception.
    throw new Error(`failed to sync /__w/_temp from the job pod: ${message}`)
  }
}
