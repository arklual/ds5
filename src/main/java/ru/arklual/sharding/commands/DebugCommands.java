package ru.arklual.sharding.commands;

import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.cli.RouterCommandExecutor;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;

@Component
public class DebugCommands {

    private final RouterCommandExecutor executor;

    public DebugCommands(RouterCommandExecutor executor) {
        this.executor = executor;
    }

    @Command(name = "dump", description = "Dump the contents of one node")
    public String dump(
            @Option(longName = "target", description = "Target node id", required = true) String nodeId) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.DUMP_NODE)
                .nodeId(nodeId)
                .build());
    }

    @Command(name = "clusterDump", description = "Dump contents of all nodes")
    public String clusterDump() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.CLUSTER_DUMP).build());
    }

    @Command(name = "stats", description = "Show key distribution statistics")
    public String stats() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.STATS).build());
    }

    @Command(name = "ringInfo", description = "Show consistent_hashing ring positions")
    public String ringInfo() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.RING_INFO).build());
    }
}
