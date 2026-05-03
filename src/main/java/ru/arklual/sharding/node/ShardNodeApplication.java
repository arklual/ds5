package ru.arklual.sharding.node;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

@Slf4j
public class ShardNodeApplication {

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: node <nodeId> <port>");
            System.exit(1);
        }

        String nodeId = args[0];
        int port = Integer.parseInt(args[1]);

        ShardNodeServer server = new ShardNodeServer(nodeId, port);
        try {
            server.start();
            log.info("ShardNode '{}' started on port {}", nodeId, port);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutting down ShardNode '{}'...", nodeId);
                server.stop();
            }));

            Thread.currentThread().join();
        } catch (IOException e) {
            log.error("Failed to start ShardNode: {}", e.getMessage());
            System.exit(1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            server.stop();
        }
    }
}
