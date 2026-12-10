/**
 * Shared line-based TCP contract for the Coordinator and Workers. Each message
 * is one UTF-8 line terminated by LF. Fields are separated by a literal pipe.
 * The format has no escaping, so text fields cannot contain pipe, CR, or LF.
 *
 * <pre>
 * Worker      to Coordinator  REGISTER|workerName|cores|deviceType
 * Worker      to Coordinator  GET_CHUNK|workerId
 * Coordinator to Worker       CHUNK|chunkId|leaseId|start|end|targetHash|length|charset
 * Worker      to Coordinator  HEARTBEAT|workerId|hashesComputed
 * Worker      to Coordinator  DONE|workerId|chunkId|leaseId|hashesComputed
 * Worker      to Coordinator  FOUND|workerId|chunkId|leaseId|plaintext
 * Coordinator to all Workers  ABORT|plaintext
 * Coordinator to Worker       NO_MORE_WORK
 * </pre>
 *
 * <p>A Worker sends REGISTER first. Its workerName is its workerId, so it can
 * use that value immediately on the same connection. The Coordinator binds
 * the name to that connection, rejects concurrent duplicate registrations,
 * and accepts later Worker messages only when their workerId matches the bound
 * name. Names are case-sensitive. The protocol defines no registration reply.
 */
package protocol;
