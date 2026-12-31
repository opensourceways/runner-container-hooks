// Step outcome metrics domain (backlog#3645 exit-137, 67 failures).
//
//   ci_runner_hook_step_outcomes_total{kind,reason,exit_code}
//       Counter of job steps (script and container) by how their process ended.
//       kind      ∈ script | container
//       reason    ∈ completed | script_error | oom_killed | killed
//                  | container_error | unknown
//       exit_code ∈ 0 | 1 | 2 | 126 | 127 | 130 | 137 | 139 | 143 | other
//
// The hooks run every step inside the job container and read the container's
// terminated state on failure, which is the only place "process-level exit
// 137" can be split into OOMKilled vs. killed vs. a clean script failure.

import { MetricsDomain, MetricsReporter } from '../reporter'
import { emitHookEvent } from '../events'
import { CounterRow, LabelSet, renderCounter } from '../registry'

export const STEP_KINDS = ['script', 'container'] as const
export type StepKind = (typeof STEP_KINDS)[number]

export const STEP_REASONS = [
  'completed',
  'script_error',
  'oom_killed',
  'killed',
  'container_error',
  'unknown'
] as const
export type StepReason = (typeof STEP_REASONS)[number]

export const STEP_EXIT_CODES = [
  '0',
  '1',
  '2',
  '126',
  '127',
  '130',
  '137',
  '139',
  '143',
  'other'
] as const
export type StepExitCode = (typeof STEP_EXIT_CODES)[number]

export interface TerminatedLike {
  reason?: string
  exitCode?: number
}

export type StepOutcomeState = Record<
  StepKind,
  Record<StepReason, Record<StepExitCode, number>>
>

function newReasonMap(): Record<StepReason, Record<StepExitCode, number>> {
  const byReason = {} as Record<StepReason, Record<StepExitCode, number>>
  for (const reason of STEP_REASONS) {
    const byExitCode = {} as Record<StepExitCode, number>
    for (const code of STEP_EXIT_CODES) {
      byExitCode[code] = 0
    }
    byReason[reason] = byExitCode
  }
  return byReason
}

export function newStepOutcomeState(): StepOutcomeState {
  return { script: newReasonMap(), container: newReasonMap() }
}

export function normalizeStepOutcomeState(raw: unknown): StepOutcomeState {
  const state = newStepOutcomeState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  for (const kind of STEP_KINDS) {
    const kindRaw = source[kind]
    if (!kindRaw || typeof kindRaw !== 'object') {
      continue
    }
    for (const reason of STEP_REASONS) {
      const reasonRaw = (kindRaw as Record<string, unknown>)[reason]
      if (!reasonRaw || typeof reasonRaw !== 'object') {
        continue
      }
      for (const code of STEP_EXIT_CODES) {
        const value = (reasonRaw as Record<string, unknown>)[code]
        state[kind][reason][code] =
          typeof value === 'number' && Number.isFinite(value) && value >= 0
            ? value
            : 0
      }
    }
  }
  return state
}

/** Keeps the exit_code label finite: common codes as-is, the rest as other. */
export function stepExitCodeLabel(exitCode: number): StepExitCode {
  const text = String(exitCode)
  return (STEP_EXIT_CODES as readonly string[]).includes(text)
    ? (text as StepExitCode)
    : 'other'
}

/**
 * Derives the reason label from the container terminated state (when the
 * hook could read it) and the exit code of the step process.
 */
export function stepReason(
  exitCode: number,
  terminated?: TerminatedLike
): StepReason {
  if (exitCode === 0 && !terminated?.reason?.match(/Error|OOMKilled/)) {
    return 'completed'
  }
  if (terminated?.reason === 'OOMKilled') {
    return 'oom_killed'
  }
  if (
    terminated?.reason === 'Error' ||
    terminated?.reason === 'FailedPostStartHookError'
  ) {
    return 'container_error'
  }
  if (
    exitCode === 137 ||
    exitCode === 139 ||
    exitCode === 143 ||
    (terminated?.exitCode === 137 && terminated.reason !== 'Completed')
  ) {
    return 'killed'
  }
  if (terminated === undefined && exitCode !== 0) {
    return exitCode === 1 || exitCode === 2 ? 'script_error' : 'unknown'
  }
  return 'script_error'
}

export function renderStepOutcomeMetrics(state: StepOutcomeState): string {
  const rows: CounterRow[] = STEP_KINDS.flatMap(kind =>
    STEP_REASONS.flatMap(reason =>
      STEP_EXIT_CODES.map(exitCode => ({
        labels: [
          ['kind', kind],
          ['reason', reason],
          ['exit_code', exitCode]
        ] as LabelSet,
        value: state[kind][reason][exitCode]
      }))
    )
  )
  return renderCounter(
    'ci_runner_hook_step_outcomes_total',
    'Job steps by how their process ended (kind, reason, exit code).',
    rows
  )
}

export const STEP_OUTCOME_METRICS_DOMAIN: MetricsDomain<StepOutcomeState> = {
  key: 'stepExit',
  normalize: normalizeStepOutcomeState,
  render: renderStepOutcomeMetrics
}

export interface StepOutcomeMetrics {
  /**
   * Records one finished step. `terminated` is the job container's terminated
   * state when the hook read it; omit it when unknown.
   */
  record(kind: StepKind, exitCode: number, terminated?: TerminatedLike): void
}

export function createStepOutcomeMetrics(
  reporter: MetricsReporter
): StepOutcomeMetrics {
  reporter.register(STEP_OUTCOME_METRICS_DOMAIN)
  return {
    record(
      kind: StepKind,
      exitCode: number,
      terminated?: TerminatedLike
    ): void {
      try {
        const reason = stepReason(exitCode, terminated)
        const exitCodeLabel = stepExitCodeLabel(exitCode)
        const state = reporter.load()
        reporter.domainState(state, STEP_OUTCOME_METRICS_DOMAIN)[kind][reason][
          exitCodeLabel
        ] += 1
        reporter.persist(state)
        if (reason !== 'completed') {
          emitHookEvent('step_failed', {
            kind,
            reason,
            exit_code: exitCode,
            container_reason: terminated?.reason,
            container_exit_code: terminated?.exitCode
          })
        }
      } catch {
        // metrics must never break the step
      }
    }
  }
}
