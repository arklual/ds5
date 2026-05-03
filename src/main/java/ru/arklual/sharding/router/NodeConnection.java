package ru.arklual.sharding.router;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import ru.arklual.sharding.protocol.JsonLineCodec;
import ru.arklual.sharding.protocol.ProtocolMessage;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
public class NodeConnection {

    private static final int CONNECT_TIMEOUT_MS = 3000;
    private static final int READ_TIMEOUT_MS = 5000;

    @Getter
    private final String nodeId;
    @Getter
    private final String host;
    @Getter
    private final int port;
    private final Lock ioLock = new ReentrantLock();

    private Socket socket;
    private BufferedReader reader;
    private PrintWriter writer;

    @Setter
    @Getter
    private volatile boolean alive = true;

    public NodeConnection(String nodeId, String host, int port) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
    }

    public void connect() throws IOException {
        ioLock.lock();
        try {
            connectInternal();
        } finally {
            ioLock.unlock();
        }
    }

    public ProtocolMessage sendRequest(ProtocolMessage request) throws IOException {
        ioLock.lock();
        try {
            try {
                return doSend(request);
            } catch (IOException e) {
                log.debug("Connection to {} failed, reconnecting...", nodeId, e);
                try {
                    connectInternal();
                    return doSend(request);
                } catch (IOException retryEx) {
                    alive = false;
                    throw retryEx;
                }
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

    private void connectInternal() throws IOException {
        closeQuietly();
        Socket newSocket = new Socket();
        newSocket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
        newSocket.setSoTimeout(READ_TIMEOUT_MS);
        this.socket = newSocket;
        this.reader = new BufferedReader(new InputStreamReader(newSocket.getInputStream(), StandardCharsets.UTF_8));
        this.writer = new PrintWriter(newSocket.getOutputStream(), true, StandardCharsets.UTF_8);
        this.alive = true;
    }

    private void closeQuietly() {
        if (socket != null && !socket.isClosed()) {
            try {
                socket.close();
            } catch (IOException e) {
                log.debug("Error closing connection to {}", nodeId, e);
            }
        }
        socket = null;
        reader = null;
        writer = null;
    }

    private ProtocolMessage doSend(ProtocolMessage request) throws IOException {
        if (writer == null || reader == null) {
            connectInternal();
        }
        writer.print(JsonLineCodec.encode(request));
        writer.flush();
        String responseLine = reader.readLine();
        if (responseLine == null) {
            throw new IOException("Connection closed by " + nodeId);
        }
        return JsonLineCodec.decode(responseLine);
    }
}
