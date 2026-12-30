import * as core from '@actions/core'
import {
  deleteFileSyncMetricsGroup,
  fileSyncMetricsRetentionSeconds
} from '../src/metrics'
import { cleanupJob } from '../src/hooks/cleanup-job'

jest.mock('@actions/core', () => ({
  info: jest.fn()
}))

jest.mock('../src/k8s', () => ({
  prunePods: jest.fn().mockResolvedValue(undefined),
  pruneSecrets: jest.fn().mockResolvedValue(undefined)
}))

jest.mock('../src/metrics', () => ({
  deleteFileSyncMetricsGroup: jest.fn().mockResolvedValue(undefined),
  fileSyncMetricsRetentionSeconds: jest.fn()
}))

const mockedDelete = deleteFileSyncMetricsGroup as jest.MockedFunction<
  typeof deleteFileSyncMetricsGroup
>
const mockedRetention = fileSyncMetricsRetentionSeconds as jest.MockedFunction<
  typeof fileSyncMetricsRetentionSeconds
>
const mockedInfo = core.info as jest.MockedFunction<typeof core.info>

describe('cleanupJob file sync metrics retention', () => {
  it('deletes the pushgateway group immediately when retention is disabled', async () => {
    mockedRetention.mockReturnValue(0)

    await cleanupJob()

    expect(mockedDelete).toHaveBeenCalledTimes(1)
    expect(mockedInfo).not.toHaveBeenCalled()
  })

  it('defers pushgateway deletion when retention is configured', async () => {
    mockedRetention.mockReturnValue(300)

    await cleanupJob()

    expect(mockedDelete).not.toHaveBeenCalled()
    expect(mockedInfo).toHaveBeenCalledWith(
      expect.stringContaining('deferring pushgateway group cleanup')
    )
  })
})
