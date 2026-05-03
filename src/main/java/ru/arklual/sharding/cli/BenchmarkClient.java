package ru.arklual.sharding.cli;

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

@Slf4j
public final class BenchmarkClient implements AutoCloseable {

    private static final int CONNECT_TIMEOUT_MS = 3000;
    private static final int READ_TIMEOUT_MS = 30_000;

    private final Socket socket;
    private final BufferedReader reader;
    private final PrintWriter writer;

    public BenchmarkClient(String host, int port) throws IOException {
        this.socket = new Socket();
        this.socket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
        this.socket.setSoTimeout(READ_TIMEOUT_MS);
        this.reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        this.writer = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8);
    }

    public ProtocolMessage send(ProtocolMessage req) throws IOException {
        writer.print(JsonLineCodec.encode(req));
        writer.flush();
        String line = reader.readLine();
        if (line == null) {
            throw new IOException("Connection closed");
        }
        return JsonLineCodec.decode(line);
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException e) {
            log.debug(String.valueOf(e));
        }
    }
}
