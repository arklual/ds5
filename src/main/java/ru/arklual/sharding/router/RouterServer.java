package ru.arklual.sharding.router;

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
public class RouterServer {

    private final int port;
    private final RouterHandler handler;
    private final ExecutorService executor;
    private volatile boolean running;
    private ServerSocket serverSocket;

    public RouterServer(int port, RouterHandler handler) {
        this.port = port;
        this.handler = handler;
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    public void start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new java.net.InetSocketAddress(port));
        running = true;
        log.info("Router listening on port {}", port);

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
                ProtocolMessage response;
                try {
                    ProtocolMessage request = JsonLineCodec.decode(line);
                    response = handler.handle(request);
                } catch (Exception e) {
                    log.warn("Error decoding/handling: {}", line, e);
                    response = ProtocolMessage.builder()
                            .status(Status.ERROR)
                            .errorCode(ErrorCode.BAD_REQUEST)
                            .message(e.getMessage())
                            .build();
                }
                writer.print(JsonLineCodec.encode(response));
                writer.flush();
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
            log.warn("Error closing router socket", e);
        }
        executor.shutdown();
    }
}
