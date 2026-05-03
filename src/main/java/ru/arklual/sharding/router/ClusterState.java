package ru.arklual.sharding.router;

import lombok.Getter;
import ru.arklual.sharding.router.strategy.ConsistentHashingStrategy;
import ru.arklual.sharding.router.strategy.HashModNStrategy;
import ru.arklual.sharding.router.strategy.RangeBasedStrategy;
import ru.arklual.sharding.router.strategy.ShardingStrategy;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class ClusterState {

    private final Map<String, NodeConnection> nodes = new ConcurrentHashMap<>();

    private final RangeBasedStrategy rangeStrategy = new RangeBasedStrategy();
    private final HashModNStrategy hashModNStrategy = new HashModNStrategy();
    private final ConsistentHashingStrategy consistentHashingStrategy = new ConsistentHashingStrategy();

    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();
    private final Lock readLock = stateLock.readLock();
    private final Lock writeLock = stateLock.writeLock();

    @Getter
    private volatile ShardingStrategy activeStrategy = consistentHashingStrategy;

    public void addNode(String nodeId, NodeConnection connection) {
        writeLock.lock();
        try {
            nodes.put(nodeId, connection);
            consistentHashingStrategy.addNode(nodeId);
        } finally {
            writeLock.unlock();
        }
    }

    public NodeConnection removeNode(String nodeId) {
        writeLock.lock();
        try {
            NodeConnection removed = nodes.remove(nodeId);
            consistentHashingStrategy.removeNode(nodeId);
            return removed;
        } finally {
            writeLock.unlock();
        }
    }

    public NodeConnection getConnection(String nodeId) {
        return nodes.get(nodeId);
    }

    public Map<String, NodeConnection> getAllNodes() {
        return Collections.unmodifiableMap(nodes);
    }

    public List<String> getAllNodeIds() {
        return nodes.keySet().stream().sorted().collect(Collectors.toList());
    }

    public String getNodeForKey(String key) {
        readLock.lock();
        try {
            List<String> allNodes = getAllNodeIds();
            if (allNodes.isEmpty()) {
                return null;
            }
            return activeStrategy.getNodeForKey(key, allNodes);
        } finally {
            readLock.unlock();
        }
    }

    public void setStrategy(String strategyName) {
        writeLock.lock();
        try {
            switch (strategyName) {
                case "range" -> activeStrategy = rangeStrategy;
                case "hash_mod_n" -> activeStrategy = hashModNStrategy;
                case "consistent_hashing" -> {
                    Set<String> existingNodes = new HashSet<>(nodes.keySet());
                    for (String nodeId : existingNodes) {
                        if (!consistentHashingStrategy.hasNode(nodeId)) {
                            consistentHashingStrategy.addNode(nodeId);
                        }
                    }
                    activeStrategy = consistentHashingStrategy;
                }
                default -> throw new IllegalArgumentException("Unknown strategy: " + strategyName);
            }
        } finally {
            writeLock.unlock();
        }
    }
}
