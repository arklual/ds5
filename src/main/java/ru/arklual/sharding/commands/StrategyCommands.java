package ru.arklual.sharding.commands;

import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.cli.RouterCommandExecutor;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;

import java.util.Arrays;
import java.util.List;

@Component
public class StrategyCommands {

    private final RouterCommandExecutor executor;

    public StrategyCommands(RouterCommandExecutor executor) {
        this.executor = executor;
    }

    @Command(name = "setRanges", description = "Set boundaries for range strategy (space-separated)")
    public String setRanges(
            @Option(longName = "boundaries", description = "Boundaries, space-separated", required = true) String boundaries) {
        List<String> list = Arrays.stream(boundaries.trim().split("\\s+")).filter(s -> !s.isBlank()).toList();
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.SET_RANGES)
                .boundaries(list)
                .build());
    }

    @Command(name = "setVnodes", description = "Set virtual nodes per physical node (consistent_hashing)")
    public String setVnodes(
            @Option(longName = "count", description = "Vnode count", required = true) int count) {
        return executor.sendAndFormat(ProtocolMessage.builder()
                .type(MessageType.SET_VNODES)
                .count(count)
                .build());
    }

    @Command(name = "migrateData", description = "Manually trigger data migration (rebalance)")
    public String migrateData() {
        return executor.sendAndFormat(ProtocolMessage.builder().type(MessageType.MIGRATE_DATA).build());
    }
}
