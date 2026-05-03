package ru.arklual.sharding.node;

import lombok.extern.slf4j.Slf4j;
import ru.arklual.sharding.protocol.ErrorCode;
import ru.arklual.sharding.protocol.JsonLineCodec;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
public class ShardNodeServer {

    private final int port;
    private final ShardNodeHandler handler;
    private final ExecutorService executor;
    private volatile boolean running;
    private ServerSocket serverSocket;

    public ShardNodeServer(String nodeId, int port) {
        this.port = port;
        this.handler = new ShardNodeHandler(nodeId);
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    public void start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new java.net.InetSocketAddress(port));
        running = true;
        log.info("ShardNode listening on port {}", port);

        executor.submit(() -> {
            while (running) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    executor.submit(() -> handleConnection(clientSocket));
                } catch (IOException e) {
                    if (running) {
                        log.warn("Error accepting connection", e);
                    }
                }
            }
        });
    }

    private void handleConnection(Socket socket) {
        try (socket;
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             PrintWriter writer = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8)) {

            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                try {
                    ProtocolMessage request = JsonLineCodec.decode(line);
                    ProtocolMessage response = handler.handle(request);
                    writer.print(JsonLineCodec.encode(response));
                    writer.flush();
                } catch (Exception e) {
                    log.warn("Error processing request: {}", line, e);
                    ProtocolMessage errorResponse = ProtocolMessage.builder()
                            .status(Status.ERROR)
                            .errorCode(ErrorCode.BAD_REQUEST)
                            .message("Failed to process request: " + e.getMessage())
                            .build();
                    writer.print(JsonLineCodec.encode(errorResponse));
                    writer.flush();
                }
            }
        } catch (IOException e) {
            log.debug("Connection closed", e);
        }
    }

    public void stop() {
        running = false;
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException e) {
            log.warn("Error closing server socket", e);
        }
        executor.shutdown();
    }
}
