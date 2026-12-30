import * as core from '@actions/core'
import { prunePods, pruneSecrets } from '../k8s'
import {
  deleteFileSyncMetricsGroup,
  fileSyncMetricsRetentionSeconds
} from '../metrics'

export async function cleanupJob(): Promise<void> {
  await Promise.all([prunePods(), pruneSecrets()])
  const retentionSeconds = fileSyncMetricsRetentionSeconds()
  if (retentionSeconds > 0) {
    core.info(
      `[fileSyncMetrics] deferring pushgateway group cleanup; retention=${retentionSeconds}s`
    )
    return
  }
  // Remove this pod's Pushgateway group so dead pods do not accumulate
  // series in the central Pushgateway; best-effort and never throws.
  await deleteFileSyncMetricsGroup()
}
