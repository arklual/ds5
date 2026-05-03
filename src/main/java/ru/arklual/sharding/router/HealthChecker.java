package ru.arklual.sharding.router;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Slf4j
public class HealthChecker {

    private static final int PROBE_TIMEOUT_MS = 1500;

    private final ClusterState clusterState;
    private final long intervalSeconds;
    private final ScheduledExecutorService scheduler;

    public HealthChecker(ClusterState clusterState, long intervalSeconds) {
        this.clusterState = clusterState;
        this.intervalSeconds = intervalSeconds;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "health-checker");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkAll, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
        log.info("HealthChecker started, interval={}s", intervalSeconds);
    }

    private void checkAll() {
        for (NodeConnection conn : clusterState.getAllNodes().values()) {
            try {
                boolean wasAlive = conn.isAlive();
                boolean isAlive = probe(conn.getHost(), conn.getPort());
                conn.setAlive(isAlive);
                if (wasAlive && !isAlive) {
                    log.warn("Node went DOWN: {} ({}:{})", conn.getNodeId(), conn.getHost(), conn.getPort());
                } else if (!wasAlive && isAlive) {
                    log.info("Node back UP: {}", conn.getNodeId());
                    try {
                        conn.connect();
                    } catch (IOException e) {
                        log.debug("Reconnect failed", e);
                    }
                }
            } catch (Exception e) {
                log.debug("Health check error for {}", conn.getNodeId(), e);
            }
        }
    }

    private boolean probe(String host, int port) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), PROBE_TIMEOUT_MS);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            scheduler.shutdownNow();
        }
    }
}
