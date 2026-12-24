export type FailureAction = 'fail' | 'wait' | 'ignore'

export type FailureRule =
  | { action: 'fail' }
  | { action: 'wait'; graceSeconds: number }
  | { action: 'ignore' }

export interface ErrorPolicy {
  prepareJobTimeoutSeconds: number
  waitingReasons: Record<string, FailureRule>
  terminatedReasons: Record<string, FailureRule>
  eventReasons: Record<string, FailureRule>
  imagePull: {
    permanentMessagePatterns: RegExp[]
    startedEventReason: string
    failedEventReasons: string[]
  }
}

// `fail`: fail immediately. `wait`: fail after graceSeconds. `ignore`: diagnostics only.
export const ERROR_POLICY: ErrorPolicy = {
  prepareJobTimeoutSeconds: 10 * 60,
  waitingReasons: {
    InvalidImageName: { action: 'fail' },
    CreateContainerConfigError: { action: 'fail' },
    ImagePullBackOff: { action: 'wait', graceSeconds: 5 * 60 },
    ErrImagePull: { action: 'wait', graceSeconds: 5 * 60 }
  },
  terminatedReasons: {
    OOMKilled: { action: 'fail' },
    Error: { action: 'fail' },
    FailedPostStartHookError: { action: 'fail' }
  },
  eventReasons: {
    FailedMount: { action: 'wait', graceSeconds: 5 * 60 },
    FailedBinding: { action: 'wait', graceSeconds: 5 * 60 },
    FailedScheduling: { action: 'ignore' }
  },
  imagePull: {
    permanentMessagePatterns: [
      /manifest .*not found/i,
      /pull access denied/i,
      /unauthorized/i,
      /repository does not exist/i,
      /image not known/i,
      /denied: requested access/i,
      /no such image/i
    ],
    startedEventReason: 'Pulling',
    failedEventReasons: [
      'FailedPullImage',
      'BackOffPullImage',
      'Failed',
      'BackOff',
      'InspectFailed'
    ]
  }
}
