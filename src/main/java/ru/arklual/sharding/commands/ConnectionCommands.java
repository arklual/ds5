package ru.arklual.sharding.commands;

import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.cli.RouterClient;
import ru.arklual.sharding.cli.RouterCommandExecutor;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;

import java.io.IOException;

@Component
public class ConnectionCommands {

    private final RouterClient client;
    private final RouterCommandExecutor executor;

    public ConnectionCommands(RouterClient client, RouterCommandExecutor executor) {
        this.client = client;
        this.executor = executor;
    }

    @Command(name = "connect", description = "Connect CLI to a Router instance")
    public String connect(
            @Option(longName = "host", description = "Router host", defaultValue = "localhost") String host,
            @Option(longName = "port", description = "Router port", defaultValue = "8080") int port) {
        try {
            client.connect(host, port);
            return "Connected to router at " + host + ":" + port;
        } catch (IOException e) {
            return "Failed to connect: " + e.getMessage();
        }
    }

    @Command(name = "disconnect", description = "Disconnect from the Router")
    public String disconnect() {
        client.close();
        return "Disconnected";
    }

    @Command(name = "ping", description = "Ping the connected Router via CLUSTER_INFO")
    public String ping() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.CLUSTER_INFO).build());
    }
}
