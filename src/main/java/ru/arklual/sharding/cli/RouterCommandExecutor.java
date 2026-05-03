package ru.arklual.sharding.cli;

import org.springframework.stereotype.Component;
import ru.arklual.sharding.protocol.ProtocolMessage;

import java.io.IOException;

@Component
public class RouterCommandExecutor {

    private final RouterClient client;
    private final ResponseFormatter formatter;

    public RouterCommandExecutor(RouterClient client, ResponseFormatter formatter) {
        this.client = client;
        this.formatter = formatter;
    }

    public String sendAndFormat(ProtocolMessage request) {
        try {
            return formatter.formatResponse(client.send(request));
        } catch (IOException e) {
            return "Failed: " + e.getMessage();
        }
    }
}
