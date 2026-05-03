package ru.arklual.sharding.commands;

import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.cli.RouterCommandExecutor;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;

@Component
public class ClusterCommands {

    private final RouterCommandExecutor executor;

    public ClusterCommands(RouterCommandExecutor executor) {
        this.executor = executor;
    }

    @Command(name = "addNode", description = "Add a shard node to the cluster")
    public String addNode(
            @Option(longName = "id", description = "Node id", required = true) String nodeId,
            @Option(longName = "host", description = "Node host", defaultValue = "localhost") String host,
            @Option(longName = "port", description = "Node port", required = true) int port) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.ADD_NODE)
                .nodeId(nodeId)
                .host(host)
                .port(port)
                .build());
    }

    @Command(name = "removeNode", description = "Remove a shard node from the cluster")
    public String removeNode(
            @Option(longName = "id", description = "Node id", required = true) String nodeId) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.REMOVE_NODE)
                .nodeId(nodeId)
                .build());
    }

    @Command(name = "listNodes", description = "List nodes in the cluster")
    public String listNodes() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.LIST_NODES).build());
    }

    @Command(name = "setStrategy", description = "Set sharding strategy: range | hash_mod_n | consistent_hashing")
    public String setStrategy(
            @Option(longName = "name", description = "Strategy name", required = true) String name,
            @Option(longName = "force", description = "Force switch (data will be lost)", defaultValue = "false") boolean force) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.SET_STRATEGY)
                .strategy(name)
                .force(force)
                .build());
    }

    @Command(name = "clusterInfo", description = "Show cluster status: strategy, nodes, settings")
    public String clusterInfo() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.CLUSTER_INFO).build());
    }
}
