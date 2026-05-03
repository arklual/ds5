package ru.arklual.sharding.commands;

import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.cli.RouterCommandExecutor;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;

@Component
public class DataCommands {

    private final RouterCommandExecutor executor;

    public DataCommands(RouterCommandExecutor executor) {
        this.executor = executor;
    }

    @Command(name = "put", description = "Put a key-value pair")
    public String put(
            @Option(longName = "key", description = "Key", required = true) String key,
            @Option(longName = "value", description = "Value", required = true) String value) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.CLIENT_PUT)
                .key(key)
                .value(value)
                .build());
    }

    @Command(name = "get", description = "Get value by key")
    public String get(
            @Option(longName = "key", description = "Key", required = true) String key) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.CLIENT_GET)
                .key(key)
                .build());
    }

    @Command(name = "delete", description = "Delete a key")
    public String delete(
            @Option(longName = "key", description = "Key", required = true) String key) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.CLIENT_DELETE)
                .key(key)
                .build());
    }
}
