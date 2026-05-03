package ru.arklual.sharding.cli;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.protocol.JsonLineCodec;
import ru.arklual.sharding.protocol.ProtocolMessage;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
@Component
public class RouterClient {

    private static final int CONNECT_TIMEOUT_MS = 3000;
    private static final int READ_TIMEOUT_MS = 30_000;

    private final Lock ioLock = new ReentrantLock();

    @Getter
    private String host = "localhost";

    @Getter
    private int port = 8080;

    private Socket socket;
    private BufferedReader reader;
    private PrintWriter writer;

    public void connect(String host, int port) throws IOException {
        ioLock.lock();
        try {
            connectLocked(host, port);
        } finally {
            ioLock.unlock();
        }
    }

    private void connectLocked(String host, int port) throws IOException {
        closeQuietly();
        this.host = host;
        this.port = port;
        Socket newSocket = new Socket();
        newSocket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
        newSocket.setSoTimeout(READ_TIMEOUT_MS);
        this.socket = newSocket;
        this.reader = new BufferedReader(new InputStreamReader(newSocket.getInputStream(), StandardCharsets.UTF_8));
        this.writer = new PrintWriter(newSocket.getOutputStream(), true, StandardCharsets.UTF_8);
        log.info("Connected to router at {}:{}", host, port);
    }

    public boolean isConnected() {
        ioLock.lock();
        try {
            return socket != null && socket.isConnected() && !socket.isClosed();
        } finally {
            ioLock.unlock();
        }
    }

    public ProtocolMessage send(ProtocolMessage request) throws IOException {
        ioLock.lock();
        try {
            if (socket == null || socket.isClosed()) {
                connectLocked(host, port);
            }
            if (request.getRequestId() == null) {
                request.setRequestId(UUID.randomUUID().toString());
            }
            try {
                writer.print(JsonLineCodec.encode(request));
                writer.flush();
                String line = reader.readLine();
                if (line == null) {
                    closeQuietly();
                    throw new IOException("Connection closed by router");
                }
                return JsonLineCodec.decode(line);
            } catch (IOException e) {
                closeQuietly();
                throw e;
            }
        } finally {
            ioLock.unlock();
        }
    }

    public void close() {
        ioLock.lock();
        try {
            closeQuietly();
        } finally {
            ioLock.unlock();
        }
    }

    private void closeQuietly() {
        if (socket != null && !socket.isClosed()) {
            try {
                socket.close();
            } catch (IOException e) {
                log.debug("Error closing client socket: {}", e.getMessage());
            }
        }
        socket = null;
        reader = null;
        writer = null;
    }
}
