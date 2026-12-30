package com.webhook.engine.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.webhook.engine.resilience.HashedTimingWheel;
import com.webhook.engine.resilience.SieveCache;
import com.webhook.engine.resilience.TokenBucketRateLimiter;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Standalone concurrent microbenchmark runner comparing the engine's custom data structures
 * against simpler JDK baselines on Java 21 virtual threads.
 */
public final class AlgorithmMicrobenchmarkRunner {

    private static final int WORKERS = 32;
    private static final int WARMUP_ROUNDS = 2;
    private static final int MEASURED_ROUNDS = 5;
    private static final Runnable NOOP_TASK = () -> {};

    private static volatile long blackhole;

    private AlgorithmMicrobenchmarkRunner() {}

    public static void main(String[] args) throws Exception {
        Path outputPath = Path.of(args.length > 0 ? args[0] : "loadtest/results/microbenchmarks.json");
        String gitSha = args.length > 1 ? args[1] : "unknown";
        if (outputPath.getParent() != null) {
            Files.createDirectories(outputPath.getParent());
        }

        Map<String, Object> report = new LinkedHashMap<>();
        report.put("gitSha", gitSha);
        report.put("timestamp", Instant.now().toString());
        report.put("javaVersion", System.getProperty("java.version"));
        report.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        report.put("workers", WORKERS);
        report.put("warmupRounds", WARMUP_ROUNDS);
        report.put("measuredRounds", MEASURED_ROUNDS);

        Map<String, Object> benchmarks = new LinkedHashMap<>();
        benchmarks.put("hashed_timing_wheel_vs_scheduled_executor", benchTimingWheel());
        benchmarks.put("sieve_cache_vs_synchronized_lru", benchSieveCache());
        benchmarks.put("cas_gcra_vs_synchronized_token_bucket", benchRateLimiter());
        report.put("benchmarks", benchmarks);

        ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        mapper.writeValue(outputPath.toFile(), report);
        System.out.println("Wrote microbenchmark results to " + outputPath);
        System.out.println(mapper.writeValueAsString(report));
    }

    private static Map<String, Object> benchTimingWheel() throws Exception {
        int opsPerThread = 2_500; // 80,000 ops/round across 32 virtual threads
        BenchmarkStats custom;
        try (HashedTimingWheel wheel = new HashedTimingWheel(20, 512, "bench-wheel")) {
            custom = runBenchmark("HashedTimingWheel", opsPerThread, (tid, i) -> {
                HashedTimingWheel.Timeout timeout = wheel.schedule(NOOP_TASK, 5_000L);
                if (timeout.cancel()) {
                    blackhole++;
                }
            });
        }

        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
        executor.setRemoveOnCancelPolicy(true);
        BenchmarkStats baseline;
        try {
            baseline = runBenchmark("ScheduledThreadPoolExecutor(removeOnCancel=true)", opsPerThread, (tid, i) -> {
                ScheduledFuture<?> future = executor.schedule(NOOP_TASK, 5_000L, TimeUnit.MILLISECONDS);
                if (future.cancel(false)) {
                    blackhole++;
                }
            });
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        return comparison("schedule+cancel 5s deadline (32 virtual threads)", custom, baseline);
    }

    private static Map<String, Object> benchSieveCache() throws Exception {
        int opsPerThread = 5_000; // 160,000 ops/round across 32 virtual threads
        int capacity = 4_096;

        SieveCache<Integer, Integer> sieve = new SieveCache<>(capacity);
        BenchmarkStats custom = runBenchmark("SieveCache(4096)", opsPerThread, (tid, i) -> {
            int key = pickCacheKey(tid, i);
            Integer val = sieve.get(key);
            if (val == null) {
                sieve.put(key, key);
                blackhole += key;
            } else {
                blackhole += val;
            }
        });

        Map<Integer, Integer> syncLru = Collections.synchronizedMap(
                new LinkedHashMap<>(capacity, 0.75f, true) {
                    @Override
                    protected boolean removeEldestEntry(Map.Entry<Integer, Integer> eldest) {
                        return size() > capacity;
                    }
                });
        BenchmarkStats baseline = runBenchmark("Collections.synchronizedMap(LinkedHashMap LRU, 4096)", opsPerThread, (tid, i) -> {
            int key = pickCacheKey(tid, i);
            Integer val = syncLru.get(key);
            if (val == null) {
                syncLru.put(key, key);
                blackhole += key;
            } else {
                blackhole += val;
            }
        });

        return comparison("80% hot [0,512) / 20% cold [512,8192) get+put (32 virtual threads)", custom, baseline);
    }

    private static int pickCacheKey(int tid, int iter) {
        int hash = mix32(tid * 0x9E3779B9 + iter);
        if ((hash & 0x7FFFFFFF) % 10 < 8) {
            return (hash >>> 4) & 511;
        }
        return 512 + ((hash >>> 4) & 7_679);
    }

    private static Map<String, Object> benchRateLimiter() throws Exception {
        int opsPerThread = 5_000; // 160,000 ops/round across 32 virtual threads
        String[] keys = {"ep-0", "ep-1", "ep-2", "ep-3"};
        Clock clock = Clock.systemUTC();

        TokenBucketRateLimiter casGcra = new TokenBucketRateLimiter(clock);
        BenchmarkStats custom = runBenchmark("CAS GCRA TokenBucketRateLimiter", opsPerThread, (tid, i) -> {
            String key = keys[(tid + i) & 3];
            if (casGcra.tryAcquire(key, 10_000_000, 10_000_000.0)) {
                blackhole++;
            }
        });

        SynchronizedTokenBucketBaseline syncBucket = new SynchronizedTokenBucketBaseline(clock);
        BenchmarkStats baseline = runBenchmark("Synchronized per-bucket TokenBucket", opsPerThread, (tid, i) -> {
            String key = keys[(tid + i) & 3];
            if (syncBucket.tryAcquire(key, 10_000_000, 10_000_000.0)) {
                blackhole++;
            }
        });

        return comparison("tryAcquire contending on 4 hot keys (32 virtual threads)", custom, baseline);
    }

    @FunctionalInterface
    private interface WorkOp {
        void run(int threadId, int iteration);
    }

    private record BenchmarkStats(
            String implementation,
            long totalOps,
            double opsPerSec,
            double avgNsPerOp,
            long p50Ns,
            long p99Ns) {
        Map<String, Object> toMap() {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("implementation", implementation);
            map.put("totalOps", totalOps);
            map.put("opsPerSec", Math.round(opsPerSec * 100.0) / 100.0);
            map.put("avgNsPerOp", Math.round(avgNsPerOp * 100.0) / 100.0);
            map.put("p50Ns", p50Ns);
            map.put("p99Ns", p99Ns);
            return map;
        }
    }

    private static Map<String, Object> comparison(String workload, BenchmarkStats custom, BenchmarkStats baseline) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("workload", workload);
        map.put("custom", custom.toMap());
        map.put("baseline", baseline.toMap());
        double speedup = baseline.opsPerSec() > 0 ? custom.opsPerSec() / baseline.opsPerSec() : 0.0;
        map.put("throughputSpeedup", Math.round(speedup * 100.0) / 100.0);
        return map;
    }

    private static BenchmarkStats runBenchmark(String name, int opsPerThread, WorkOp op) throws Exception {
        for (int w = 0; w < WARMUP_ROUNDS; w++) {
            executeRound(opsPerThread, op, false);
        }

        long totalOps = 0L;
        long totalWallNanos = 0L;
        long totalOpNanos = 0L;
        List<long[]> allLatencies = new ArrayList<>(MEASURED_ROUNDS * WORKERS);

        for (int r = 0; r < MEASURED_ROUNDS; r++) {
            RoundResult res = executeRound(opsPerThread, op, true);
            totalOps += (long) WORKERS * opsPerThread;
            totalWallNanos += res.wallNanos;
            totalOpNanos += res.sumOpNanos;
            allLatencies.addAll(res.latencies);
        }

        long[] merged = new long[(int) totalOps];
        int offset = 0;
        for (long[] arr : allLatencies) {
            System.arraycopy(arr, 0, merged, offset, arr.length);
            offset += arr.length;
        }
        Arrays.sort(merged);
        double opsPerSec = totalOps / (totalWallNanos / 1_000_000_000.0);
        double avgNsPerOp = (double) totalOpNanos / totalOps;
        long p50Ns = merged[(int) Math.min(merged.length - 1, Math.round((merged.length - 1) * 0.50))];
        long p99Ns = merged[(int) Math.min(merged.length - 1, Math.round((merged.length - 1) * 0.99))];

        return new BenchmarkStats(name, totalOps, opsPerSec, avgNsPerOp, p50Ns, p99Ns);
    }

    private record RoundResult(long wallNanos, long sumOpNanos, List<long[]> latencies) {}

    private static RoundResult executeRound(int opsPerThread, WorkOp op, boolean capture) throws Exception {
        CountDownLatch ready = new CountDownLatch(WORKERS);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(WORKERS);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        long[][] perThreadLatencies = capture ? new long[WORKERS][opsPerThread] : null;
        long[] perThreadSums = capture ? new long[WORKERS] : null;

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int t = 0; t < WORKERS; t++) {
                final int tid = t;
                exec.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        long sum = 0L;
                        for (int i = 0; i < opsPerThread; i++) {
                            if (capture) {
                                long t0 = System.nanoTime();
                                op.run(tid, i);
                                long dt = System.nanoTime() - t0;
                                perThreadLatencies[tid][i] = dt;
                                sum += dt;
                            } else {
                                op.run(tid, i);
                            }
                        }
                        if (capture) {
                            perThreadSums[tid] = sum;
                        }
                    } catch (Throwable ex) {
                        failure.compareAndSet(null, ex);
                    } finally {
                        done.countDown();
                    }
                });
            }
            ready.await();
            long wallStart = System.nanoTime();
            start.countDown();
            done.await();
            long wallNanos = System.nanoTime() - wallStart;
            if (failure.get() != null) {
                throw new RuntimeException("Benchmark failed", failure.get());
            }
            if (!capture) {
                return new RoundResult(wallNanos, 0L, List.of());
            }
            long sumOp = 0L;
            List<long[]> list = new ArrayList<>(WORKERS);
            for (int t = 0; t < WORKERS; t++) {
                sumOp += perThreadSums[t];
                list.add(perThreadLatencies[t]);
            }
            return new RoundResult(wallNanos, sumOp, list);
        }
    }

    private static int mix32(int x) {
        x ^= (x >>> 16);
        x *= 0x7FEB352D;
        x ^= (x >>> 15);
        x *= 0x846CA68B;
        x ^= (x >>> 16);
        return x;
    }

    private static final class SynchronizedTokenBucketBaseline {
        private final Clock clock;
        private final ConcurrentMap<String, Bucket> buckets = new ConcurrentHashMap<>();

        private SynchronizedTokenBucketBaseline(Clock clock) {
            this.clock = clock;
        }

        boolean tryAcquire(String key, int capacity, double refillPerSecond) {
            Bucket bucket = buckets.computeIfAbsent(key, k -> new Bucket(capacity, clock.millis()));
            synchronized (bucket) {
                long now = clock.millis();
                long elapsed = now - bucket.lastRefillMillis;
                if (elapsed > 0) {
                    bucket.tokens = Math.min(capacity, bucket.tokens + (elapsed / 1000.0) * refillPerSecond);
                    bucket.lastRefillMillis = now;
                } else {
                    bucket.tokens = Math.min(capacity, bucket.tokens);
                }
                if (bucket.tokens >= 1.0) {
                    bucket.tokens -= 1.0;
                    return true;
                }
                return false;
            }
        }

        private static final class Bucket {
            double tokens;
            long lastRefillMillis;

            Bucket(double tokens, long lastRefillMillis) {
                this.tokens = tokens;
                this.lastRefillMillis = lastRefillMillis;
            }
        }
    }
}
