package ru.arklual.sharding.cli;

public record BenchmarkResult(
        int totalOps,
        int errors,
        long durationMs,
        double opsPerSec,
        double avgLatencyMs,
        double p50,
        double p95,
        double p99,
        int putOps,
        int getOps) {
}
