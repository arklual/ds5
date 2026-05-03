package ru.arklual.sharding.router;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

@Slf4j
public class RouterApplication {

    private static final long HEALTH_CHECK_INTERVAL_SEC = 5;

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: router <port>");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);

        ClusterState clusterState = new ClusterState();
        RouterHandler handler = new RouterHandler(clusterState);
        RouterServer server = new RouterServer(port, handler);
        HealthChecker healthChecker = new HealthChecker(clusterState, HEALTH_CHECK_INTERVAL_SEC);

        try {
            server.start();
            healthChecker.start();
            log.info("Router started on port {}", port);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutting down Router...");
                healthChecker.stop();
                server.stop();
                for (NodeConnection conn : clusterState.getAllNodes().values()) {
                    conn.close();
                }
            }));

            Thread.currentThread().join();
        } catch (IOException e) {
            log.error("Failed to start Router: {}", e.getMessage());
            System.exit(1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
