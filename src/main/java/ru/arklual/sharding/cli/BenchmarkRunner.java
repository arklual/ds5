package ru.arklual.sharding.cli;

import lombok.extern.slf4j.Slf4j;
import ru.arklual.sharding.protocol.ErrorCode;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;

import java.io.IOException;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class BenchmarkRunner {

    private final String host;
    private final int port;

    public BenchmarkRunner(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public int loadKeys(int count, String prefix, int parallelism) throws InterruptedException {
        int workerCount = Math.max(1, parallelism);
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        AtomicInteger written = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(workerCount);
        try {
            int chunkSize = (count + workerCount - 1) / workerCount;
            for (int t = 0; t < workerCount; t++) {
                final int from = t * chunkSize;
                final int to = Math.min(count, from + chunkSize);
                pool.submit(() -> {
                    try (BenchmarkClient client = new BenchmarkClient(host, port)) {
                        for (int i = from; i < to; i++) {
                            String key = prefix + ":" + String.format("%06d", i);
                            ProtocolMessage req = ProtocolMessage.builder()
                                    .requestId(UUID.randomUUID().toString())
                                    .type(MessageType.CLIENT_PUT)
                                    .key(key)
                                    .value("v-" + i)
                                    .build();
                            ProtocolMessage resp = client.send(req);
                            if (Status.OK == resp.getStatus()) {
                                written.incrementAndGet();
                            }
                        }
                    } catch (Exception e) {
                        log.warn("Loader failed", e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            done.await();
        } finally {
            pool.shutdown();
        }
        return written.get();
    }

    public BenchmarkResult runWorkload(int totalOps, int threads, double putRatio,
                                       String keyPrefix, int keySpace) throws InterruptedException {

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        ConcurrentLinkedQueue<Long> latenciesNs = new ConcurrentLinkedQueue<>();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger puts = new AtomicInteger();
        AtomicInteger gets = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(threads);

        long start = System.nanoTime();
        try {
            int opsPerThread = (totalOps + threads - 1) / threads;
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    Random rnd = ThreadLocalRandom.current();
                    try (BenchmarkClient client = new BenchmarkClient(host, port)) {
                        for (int i = 0; i < opsPerThread; i++) {
                            int keyIdx = rnd.nextInt(keySpace);
                            String key = keyPrefix + ":" + String.format("%06d", keyIdx);
                            boolean isPut = rnd.nextDouble() < putRatio;
                            ProtocolMessage req = isPut
                                    ? buildPut(key, keyIdx)
                                    : buildGet(key);
                            if (isPut) {
                                puts.incrementAndGet();
                            } else {
                                gets.incrementAndGet();
                            }
                            long opStart = System.nanoTime();
                            try {
                                ProtocolMessage resp = client.send(req);
                                latenciesNs.add(System.nanoTime() - opStart);
                                if (Status.OK != resp.getStatus()
                                        && resp.getErrorCode() != ErrorCode.KEY_NOT_FOUND) {
                                    errors.incrementAndGet();
                                }
                            } catch (IOException e) {
                                errors.incrementAndGet();
                            }
                        }
                    } catch (Exception e) {
                        log.warn("Worker failed", e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            done.await();
        } finally {
            pool.shutdown();
        }
        long durationNs = System.nanoTime() - start;
        long durationMs = durationNs / 1_000_000;

        long[] sortedLatencies = latenciesNs.stream().mapToLong(Long::longValue).sorted().toArray();
        int totalDone = sortedLatencies.length;
        double opsPerSec = totalDone == 0 ? 0 : (double) totalDone * 1_000_000_000 / durationNs;
        double avgMs = totalDone == 0 ? 0 : averageMs(sortedLatencies);
        double p50 = percentileMs(sortedLatencies, 0.50);
        double p95 = percentileMs(sortedLatencies, 0.95);
        double p99 = percentileMs(sortedLatencies, 0.99);

        return new BenchmarkResult(totalDone, errors.get(), durationMs, opsPerSec,
                avgMs, p50, p95, p99, puts.get(), gets.get());
    }

    private ProtocolMessage buildPut(String key, int keyIdx) {
        return ProtocolMessage.builder()
                .requestId(UUID.randomUUID().toString())
                .type(MessageType.CLIENT_PUT)
                .key(key)
                .value("v-" + keyIdx)
                .build();
    }

    private ProtocolMessage buildGet(String key) {
        return ProtocolMessage.builder()
                .requestId(UUID.randomUUID().toString())
                .type(MessageType.CLIENT_GET)
                .key(key)
                .build();
    }

    private double averageMs(long[] latenciesNs) {
        long sum = 0;
        for (long l : latenciesNs) {
            sum += l;
        }
        return (double) sum / latenciesNs.length / 1_000_000;
    }

    private double percentileMs(long[] sortedLatencies, double pct) {
        if (sortedLatencies.length == 0) {
            return 0;
        }
        int idx = (int) Math.ceil(pct * sortedLatencies.length) - 1;
        if (idx < 0) {
            idx = 0;
        }
        if (idx >= sortedLatencies.length) {
            idx = sortedLatencies.length - 1;
        }
        return sortedLatencies[idx] / 1_000_000.0;
    }
}
