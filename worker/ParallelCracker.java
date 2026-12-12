package worker;

import java.nio.charset.StandardCharsets;
import java.security.DigestException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class ParallelCracker {
    private static final int PROGRESS_FLUSH_BATCH = 4096;
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5L;

    public Optional<String> crack(
            long start,
            long end,
            String targetHashHex,
            int length,
            String charset,
            int numThreads) {
        return crack(start, end, targetHashHex, length, charset, numThreads, new AtomicBoolean(false), null);
    }

    public Optional<String> crack(
            long start,
            long end,
            String targetHashHex,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag) {
        return crack(start, end, targetHashHex, length, charset, numThreads, stopFlag, null);
    }

    public Optional<String> crack(
            long start,
            long end,
            String targetHashHex,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag,
            LongAdder hashesComputed) {
        return crack(start, end, targetHashHex, length, charset, numThreads, stopFlag, hashesComputed, null);
    }

    public Optional<String> crack(
            long start,
            long end,
            String targetHashHex,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag,
            LongAdder hashesComputed,
            ExecutorService sharedExecutor) {
        byte[] targetBytes = KeyspaceConverter.sha256HexToBytes(targetHashHex);
        return crack(start, end, targetBytes, length, charset, numThreads, stopFlag, hashesComputed, sharedExecutor);
    }

    public Optional<String> crack(
            long start,
            long end,
            byte[] targetHashBytes,
            int length,
            String charset,
            int numThreads) {
        return crack(start, end, targetHashBytes, length, charset, numThreads, new AtomicBoolean(false), null);
    }

    public Optional<String> crack(
            long start,
            long end,
            byte[] targetHashBytes,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag) {
        return crack(start, end, targetHashBytes, length, charset, numThreads, stopFlag, null);
    }

    public Optional<String> crack(
            long start,
            long end,
            byte[] targetHashBytes,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag,
            LongAdder hashesComputed) {
        return crack(start, end, targetHashBytes, length, charset, numThreads, stopFlag, hashesComputed, null);
    }

    public Optional<String> crack(
            long start,
            long end,
            byte[] targetHashBytes,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag,
            LongAdder hashesComputed,
            ExecutorService sharedExecutor) {
        validateInputs(start, end, targetHashBytes, length, charset, numThreads, stopFlag);

        long totalCandidates = end - start;
        if (totalCandidates == 0L || stopFlag.get()) {
            return Optional.empty();
        }

        byte[] targetCopy = Arrays.copyOf(targetHashBytes, targetHashBytes.length);
        int effectiveThreads = (int) Math.min(numThreads, totalCandidates);
        boolean asciiFastPath = KeyspaceConverter.isAsciiCharset(charset);
        byte[] asciiCharsetBytes = asciiFastPath ? charset.getBytes(StandardCharsets.US_ASCII) : null;
        char[] charsetChars = asciiFastPath ? null : charset.toCharArray();

        AtomicReference<String> foundResult = new AtomicReference<>();
        boolean ownsExecutor = (sharedExecutor == null);
        ExecutorService executor = ownsExecutor
                ? Executors.newFixedThreadPool(effectiveThreads, createWorkerThreadFactory())
                : sharedExecutor;
        List<Future<?>> futures = new ArrayList<>(effectiveThreads);

        long baseSize = totalCandidates / effectiveThreads;
        long remainder = totalCandidates % effectiveThreads;
        long cursor = start;
        boolean interruptedOrFailed = false;

        try {
            for (int t = 0; t < effectiveThreads; t++) {
                long subSize = baseSize + (t < remainder ? 1L : 0L);
                long subStart = cursor;
                long subEnd = cursor + subSize;
                cursor = subEnd;

                if (asciiFastPath) {
                    futures.add(executor.submit(() -> searchSubRangeAscii(
                            subStart, subEnd, targetCopy, length, asciiCharsetBytes,
                            stopFlag, foundResult, hashesComputed)));
                } else {
                    futures.add(executor.submit(() -> searchSubRangeUnicode(
                            subStart, subEnd, targetCopy, length, charsetChars,
                            stopFlag, foundResult, hashesComputed)));
                }
            }

            for (Future<?> future : futures) {
                future.get();
            }
        } catch (InterruptedException e) {
            interruptedOrFailed = true;
            stopFlag.set(true);
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            interruptedOrFailed = true;
            stopFlag.set(true);
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("Worker thread failed unexpectedly.", cause);
        } finally {
            if (ownsExecutor) {
                shutdownExecutorCleanly(executor, foundResult.get() != null || stopFlag.get());
            } else if (interruptedOrFailed) {
                for (Future<?> future : futures) {
                    future.cancel(true);
                }
            }
        }

        return Optional.ofNullable(foundResult.get());
    }

    private static void searchSubRangeAscii(
            long subStart,
            long subEnd,
            byte[] targetHash,
            int length,
            byte[] charsetBytes,
            AtomicBoolean stopFlag,
            AtomicReference<String> foundResult,
            LongAdder hashesComputed) {
        // Per-thread MessageDigest and scratch buffers keep the hot loop lock-free and allocation-free.
        MessageDigest digest = createSha256Digest();
        byte[] candidateBuffer = new byte[length];
        byte[] digestBuffer = new byte[KeyspaceConverter.SHA256_BYTE_LENGTH];
        long pendingCount = 0L;

        try {
            for (long index = subStart; index < subEnd && !stopFlag.get(); index++) {
                KeyspaceConverter.writeIndexToAsciiBytes(index, length, charsetBytes, candidateBuffer);
                digest.update(candidateBuffer);
                digest.digest(digestBuffer, 0, KeyspaceConverter.SHA256_BYTE_LENGTH);

                pendingCount++;
                if (hashesComputed != null && pendingCount == PROGRESS_FLUSH_BATCH) {
                    hashesComputed.add(pendingCount);
                    pendingCount = 0L;
                }

                if (Arrays.equals(digestBuffer, targetHash)) {
                    foundResult.compareAndSet(null, new String(candidateBuffer, StandardCharsets.US_ASCII));
                    stopFlag.set(true);
                    break;
                }
            }
        } catch (DigestException e) {
            throw new IllegalStateException("SHA-256 digest computation failed.", e);
        } finally {
            if (hashesComputed != null && pendingCount > 0L) {
                hashesComputed.add(pendingCount);
            }
        }
    }

    private static void searchSubRangeUnicode(
            long subStart,
            long subEnd,
            byte[] targetHash,
            int length,
            char[] charsetChars,
            AtomicBoolean stopFlag,
            AtomicReference<String> foundResult,
            LongAdder hashesComputed) {
        MessageDigest digest = createSha256Digest();
        char[] candidateChars = new char[length];
        byte[] digestBuffer = new byte[KeyspaceConverter.SHA256_BYTE_LENGTH];
        long pendingCount = 0L;

        try {
            for (long index = subStart; index < subEnd && !stopFlag.get(); index++) {
                KeyspaceConverter.writeIndexToChars(index, length, charsetChars, candidateChars);
                String candidate = new String(candidateChars);
                digest.update(candidate.getBytes(StandardCharsets.UTF_8));
                digest.digest(digestBuffer, 0, KeyspaceConverter.SHA256_BYTE_LENGTH);

                pendingCount++;
                if (hashesComputed != null && pendingCount == PROGRESS_FLUSH_BATCH) {
                    hashesComputed.add(pendingCount);
                    pendingCount = 0L;
                }

                if (Arrays.equals(digestBuffer, targetHash)) {
                    foundResult.compareAndSet(null, candidate);
                    stopFlag.set(true);
                    break;
                }
            }
        } catch (DigestException e) {
            throw new IllegalStateException("SHA-256 digest computation failed.", e);
        } finally {
            if (hashesComputed != null && pendingCount > 0L) {
                hashesComputed.add(pendingCount);
            }
        }
    }

    private static MessageDigest createSha256Digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable in this JVM.", e);
        }
    }

    private static ThreadFactory createWorkerThreadFactory() {
        AtomicInteger threadNumber = new AtomicInteger(1);
        return runnable -> {
            Thread thread = new Thread(runnable, "cracker-worker-" + threadNumber.getAndIncrement());
            thread.setDaemon(false);
            return thread;
        };
    }

    private static void shutdownExecutorCleanly(ExecutorService executor, boolean immediate) {
        if (immediate) {
            executor.shutdownNow();
        } else {
            executor.shutdown();
        }
        try {
            if (!executor.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static void validateInputs(
            long start,
            long end,
            byte[] targetHashBytes,
            int length,
            String charset,
            int numThreads,
            AtomicBoolean stopFlag) {
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset must not be null or empty.");
        }
        if (length <= 0) {
            throw new IllegalArgumentException("Length must be greater than 0.");
        }
        if (start < 0 || end < start) {
            throw new IllegalArgumentException("Invalid half-open range [" + start + ", " + end + ").");
        }
        if (targetHashBytes == null || targetHashBytes.length != KeyspaceConverter.SHA256_BYTE_LENGTH) {
            throw new IllegalArgumentException(
                    "Target hash must be exactly " + KeyspaceConverter.SHA256_BYTE_LENGTH + " bytes.");
        }
        if (numThreads <= 0) {
            throw new IllegalArgumentException("Thread count must be greater than 0: " + numThreads);
        }
        if (stopFlag == null) {
            throw new IllegalArgumentException("Stop flag must not be null.");
        }
        if (end > start) {
            KeyspaceConverter.validateIndexInBounds(end - 1L, length, charset);
        }
    }
}
