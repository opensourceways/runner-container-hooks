import { prunePods, pruneSecrets } from '../k8s'
import { deleteFileSyncMetricsGroup } from '../metrics'

export async function cleanupJob(): Promise<void> {
  await Promise.all([prunePods(), pruneSecrets()])
  // Remove this pod's Pushgateway group so dead pods do not accumulate
  // series in the central Pushgateway; best-effort and never throws.
  await deleteFileSyncMetricsGroup()
}
