package coordinator;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import protocol.DeviceType;

/**
 * Decides how many candidates the next chunk for a given worker should contain. No network I/O.
 *
 * <ol>
 *   <li><b>Device cap</b>: DESKTOP workers get {@code baseChunkSize}; MOBILE workers get a fraction of it
 *       (base / 10 by default, always strictly smaller than the desktop size when base &gt; 1).</li>
 *   <li><b>Throughput</b>: if a worker's measured rate says a chunk of its cap would take longer than
 *       {@code targetChunkDurationMs}, the chunk is shrunk to roughly what it can do in that time.</li>
 *   <li><b>Lease expiry</b>: every expired lease halves the worker's cap (never below the minimum).</li>
 * </ol>
 * Chunks that were requeued keep their original size; sizing applies to freshly cut chunks.
 */
public final class AdaptiveChunkSizer {
    public static final long DEFAULT_TARGET_CHUNK_DURATION_MS = 4_000L;
    public static final int DEFAULT_MOBILE_DIVISOR = 10;

    private final long baseChunkSize;
    private final long targetChunkDurationMs;
    private final long mobileMax;
    private final long minChunkSize;
    private final Map<WorkerSession, Long> capOverrides = new ConcurrentHashMap<>();

    public AdaptiveChunkSizer(long baseChunkSize) {
        this(baseChunkSize, DEFAULT_TARGET_CHUNK_DURATION_MS, DEFAULT_MOBILE_DIVISOR);
    }

    public AdaptiveChunkSizer(long baseChunkSize, long targetChunkDurationMs, int mobileDivisor) {
        if (baseChunkSize <= 0 || targetChunkDurationMs <= 0 || mobileDivisor <= 0) {
            throw new IllegalArgumentException("Chunk size, target duration and divisor must be > 0.");
        }
        this.baseChunkSize = baseChunkSize;
        this.targetChunkDurationMs = targetChunkDurationMs;
        this.minChunkSize = Math.max(1L, Math.min(baseChunkSize,
                baseChunkSize >= 50_000L ? 50_000L : Math.max(1L, baseChunkSize / 10)));
        long mobile = Math.max(1L, baseChunkSize >= 10L ? baseChunkSize / mobileDivisor
                : Math.max(1L, baseChunkSize / 2));
        if (baseChunkSize > 1) {
            mobile = Math.min(mobile, baseChunkSize - 1);
        }
        this.mobileMax = mobile;
    }

    public long chunkSizeFor(WorkerSession session) {
        return computeChunkSize(session);
    }

    /**
     * Smaller adaptive chunk sizing for browser JS WebWorker mobile clients (base / 20, clamped to 50,000).
     */
    public long browserMobileChunkSizeFor(WorkerSession session) {
        long browserCap = Math.min(50_000L, Math.max(1L,
                baseChunkSize >= 20L ? baseChunkSize / 20L : baseChunkSize));
        if (baseChunkSize > 1) {
            browserCap = Math.min(browserCap, baseChunkSize - 1);
        }
        long floor = Math.min(Math.min(5_000L, browserCap), minChunkSize);
        long cap = Math.max(floor, Math.min(browserCap, capOverrides.getOrDefault(session, browserCap)));

        double hps = session.getLastChunkHashesPerSec();
        if (hps > 0 && cap / hps * 1000.0 > targetChunkDurationMs) {
            long desired = (long) (hps * (targetChunkDurationMs / 1000.0));
            return Math.max(floor, Math.min(cap, desired));
        }
        return cap;
    }

    public long computeChunkSize(WorkerSession session) {
        long deviceCap = deviceCap(session);
        long floor = Math.min(minChunkSize, deviceCap);
        long cap = Math.max(floor, Math.min(deviceCap, capOverrides.getOrDefault(session, deviceCap)));

        double hps = session.getLastChunkHashesPerSec();
        if (hps > 0 && cap / hps * 1000.0 > targetChunkDurationMs) {
            long desired = (long) (hps * (targetChunkDurationMs / 1000.0));
            return Math.max(floor, Math.min(cap, desired));
        }
        return cap;
    }

    /** Halves the worker's chunk cap (down to the minimum) after one of its leases expired. */
    public void recordLeaseExpired(WorkerSession session) {
        long deviceCap = deviceCap(session);
        long floor = Math.min(minChunkSize, deviceCap);
        capOverrides.compute(session, (s, current) -> {
            long cur = current == null ? deviceCap : current;
            return Math.max(floor, cur / 2);
        });
    }

    public long baseChunkSize() {
        return baseChunkSize;
    }

    public long minChunkSize() {
        return minChunkSize;
    }

    public long mobileMaxChunkSize() {
        return mobileMax;
    }

    private long deviceCap(WorkerSession session) {
        return session.getDeviceType() == DeviceType.MOBILE ? mobileMax : baseChunkSize;
    }
}
