package ru.arklual.sharding.commands;

import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.cli.BenchmarkResult;
import ru.arklual.sharding.cli.BenchmarkRunner;
import ru.arklual.sharding.cli.ResponseFormatter;
import ru.arklual.sharding.cli.RouterClient;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;

@Component
public class BenchmarkCommands {

    private final RouterClient client;
    private final ResponseFormatter formatter;

    public BenchmarkCommands(RouterClient client, ResponseFormatter formatter) {
        this.client = client;
        this.formatter = formatter;
    }

    @Command(name = "loadKeys", description = "Load N keys into the cluster (prefix:000001 ... prefix:NNNNNN)")
    public String loadKeys(
            @Option(longName = "count", description = "Number of keys", required = true) int count,
            @Option(longName = "prefix", description = "Key prefix", defaultValue = "user") String prefix,
            @Option(longName = "threads", description = "Parallelism", defaultValue = "8") int threads) {
        BenchmarkRunner runner = new BenchmarkRunner(client.getHost(), client.getPort());
        try {
            long start = System.currentTimeMillis();
            int written = runner.loadKeys(count, prefix, threads);
            long ms = System.currentTimeMillis() - start;
            return String.format(Locale.ROOT, "Loaded %d/%d keys in %d ms (%.1f ops/s)",
                    written, count, ms, written * 1000.0 / Math.max(1, ms));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "Interrupted: " + e.getMessage();
        }
    }

    @Command(name = "benchmark", description = "Run mixed PUT/GET workload (throughput + latency)")
    public String benchmark(
            @Option(longName = "ops", description = "Total operations", defaultValue = "10000") int ops,
            @Option(longName = "threads", description = "Concurrent threads", defaultValue = "16") int threads,
            @Option(longName = "putRatio", description = "Fraction of PUT ops (0..1)", defaultValue = "0.5") double putRatio,
            @Option(longName = "keySpace", description = "Number of distinct keys", defaultValue = "10000") int keySpace,
            @Option(longName = "prefix", description = "Key prefix", defaultValue = "user") String prefix,
            @Option(longName = "label", description = "Label (saved to CSV)", defaultValue = "run") String label,
            @Option(longName = "csv", description = "CSV output path", required = false) String csvPath) {
        BenchmarkRunner runner = new BenchmarkRunner(client.getHost(), client.getPort());
        try {
            BenchmarkResult r = runner.runWorkload(ops, threads, putRatio, prefix, keySpace);
            String summary = String.format(Locale.ROOT,
                    "Benchmark: %s%n  total ops:    %d (errors: %d)%n  put/get:      %d / %d%n  duration:     %d ms%n  throughput:   %.2f ops/s%n  avg latency:  %.3f ms%n  p50:          %.3f ms%n  p95:          %.3f ms%n  p99:          %.3f ms",
                    label, r.totalOps(), r.errors(), r.putOps(), r.getOps(),
                    r.durationMs(), r.opsPerSec(), r.avgLatencyMs(), r.p50(), r.p95(), r.p99());
            if (csvPath != null && !csvPath.isBlank()) {
                writeCsvRow(csvPath, label, ops, threads, putRatio, r);
                summary += "\n  csv:          appended to " + csvPath;
            }
            return summary;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "Interrupted: " + e.getMessage();
        } catch (IOException e) {
            return "CSV write failed: " + e.getMessage();
        }
    }

    @Command(name = "benchmarkRebalance", description = "Measure rebalance: addNode + migration stats; appends to CSV")
    public String benchmarkRebalance(
            @Option(longName = "id", description = "New node id", required = true) String nodeId,
            @Option(longName = "host", description = "Node host", defaultValue = "localhost") String host,
            @Option(longName = "port", description = "Node port", required = true) int port,
            @Option(longName = "label", description = "Label (saved to CSV)", defaultValue = "rebalance") String label,
            @Option(longName = "csv", description = "CSV output path", required = false) String csvPath) {
        ProtocolMessage req = ProtocolMessage.builder()
                .type(MessageType.ADD_NODE)
                .nodeId(nodeId)
                .host(host)
                .port(port)
                .build();
        try {
            long start = System.currentTimeMillis();
            ProtocolMessage resp = client.send(req);
            long ms = System.currentTimeMillis() - start;
            String formatted = formatter.formatResponse(resp);
            if (Status.OK == resp.getStatus() && csvPath != null && resp.getClusterInfo() instanceof java.util.Map<?, ?> info) {
                Object total = info.get("totalKeys");
                Object migrated = info.get("migrated");
                Object timeMs = info.get("timeMs");
                writeRebalanceRow(csvPath, label, total, migrated, timeMs, ms);
                formatted += "\n  csv: appended to " + csvPath;
            }
            return formatted;
        } catch (IOException e) {
            return "Failed: " + e.getMessage();
        }
    }

    private void writeCsvRow(String path, String label, int ops, int threads, double putRatio,
                             BenchmarkResult r) throws IOException {
        Path file = Path.of(path);
        boolean exists = Files.exists(file);
        if (file.getParent() != null && !Files.exists(file.getParent())) {
            Files.createDirectories(file.getParent());
        }
        try (BufferedWriter w = Files.newBufferedWriter(file,
                exists ? StandardOpenOption.APPEND : StandardOpenOption.CREATE)) {
            if (!exists) {
                w.write("label,ops,threads,putRatio,totalOps,errors,durationMs,opsPerSec,avgMs,p50Ms,p95Ms,p99Ms\n");
            }
            w.write(String.format(Locale.ROOT,
                    "%s,%d,%d,%.2f,%d,%d,%d,%.2f,%.3f,%.3f,%.3f,%.3f%n",
                    label, ops, threads, putRatio,
                    r.totalOps(), r.errors(), r.durationMs(), r.opsPerSec(),
                    r.avgLatencyMs(), r.p50(), r.p95(), r.p99()));
        }
    }

    private void writeRebalanceRow(String path, String label,
                                   Object totalKeys, Object migrated, Object timeMs, long wallMs) throws IOException {
        Path file = Path.of(path);
        boolean exists = Files.exists(file);
        if (file.getParent() != null && !Files.exists(file.getParent())) {
            Files.createDirectories(file.getParent());
        }
        try (BufferedWriter w = Files.newBufferedWriter(file,
                exists ? StandardOpenOption.APPEND : StandardOpenOption.CREATE)) {
            if (!exists) {
                w.write("label,totalKeys,migrated,migratedPct,timeMs,wallMs\n");
            }
            int total = totalKeys instanceof Number n ? n.intValue() : 0;
            int moved = migrated instanceof Number m ? m.intValue() : 0;
            double pct = total == 0 ? 0 : 100.0 * moved / total;
            long migMs = timeMs instanceof Number tm ? tm.longValue() : wallMs;
            w.write(String.format(Locale.ROOT, "%s,%d,%d,%.2f,%d,%d%n",
                    label, total, moved, pct, migMs, wallMs));
        }
    }
}
