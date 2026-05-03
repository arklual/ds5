package ru.arklual.sharding.router;

import lombok.extern.slf4j.Slf4j;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
public class MigrationService {

    private final ClusterState clusterState;
    private final Lock migrationLock = new ReentrantLock();

    public MigrationService(ClusterState clusterState) {
        this.clusterState = clusterState;
    }

    public MigrationResult migrateAll() {
        migrationLock.lock();
        try {
            long start = System.currentTimeMillis();
            Map<String, Map<String, String>> nodeData = dumpAllAliveNodes();
            return executeMoves(nodeData, start);
        } finally {
            migrationLock.unlock();
        }
    }

    public MigrationResult migrateOffNode(String nodeId) {
        migrationLock.lock();
        try {
            long start = System.currentTimeMillis();
            NodeConnection conn = clusterState.getConnection(nodeId);
            if (conn == null) {
                return new MigrationResult(0, 0, 0);
            }

            Map<String, Map<String, String>> snapshotBefore = dumpAllAliveNodes();
            int totalBefore = snapshotBefore.values().stream().mapToInt(Map::size).sum();
            Map<String, String> data = snapshotBefore.getOrDefault(nodeId, Collections.emptyMap());

            clusterState.removeNode(nodeId);

            int moved = redistributeKeys(data, nodeId);
            return new MigrationResult(totalBefore, moved, System.currentTimeMillis() - start);
        } finally {
            migrationLock.unlock();
        }
    }

    public MigrationResult removeAndRebalance(String nodeId) {
        migrationLock.lock();
        try {
            long start = System.currentTimeMillis();
            NodeConnection conn = clusterState.getConnection(nodeId);
            Map<String, String> removedData = (conn != null) ? dumpNode(conn) : null;
            if (removedData == null) {
                removedData = Collections.emptyMap();
            }

            clusterState.removeNode(nodeId);

            Map<String, Map<String, String>> remaining = dumpAllAliveNodes();
            MigrationResult rebalanceResult = executeMoves(remaining, start);
            int extraMoved = redistributeKeys(removedData, nodeId);

            return new MigrationResult(
                    rebalanceResult.totalKeys() + removedData.size(),
                    rebalanceResult.movedKeys() + extraMoved,
                    System.currentTimeMillis() - start);
        } finally {
            migrationLock.unlock();
        }
    }

    private int redistributeKeys(Map<String, String> data, String excludingNodeId) {
        int moved = 0;
        for (Map.Entry<String, String> entry : data.entrySet()) {
            String targetId = clusterState.getNodeForKey(entry.getKey());
            if (targetId == null || targetId.equals(excludingNodeId)) {
                continue;
            }
            if (putKey(targetId, entry.getKey(), entry.getValue())) {
                moved++;
            }
        }
        return moved;
    }

    private Map<String, Map<String, String>> dumpAllAliveNodes() {
        Map<String, Map<String, String>> result = new HashMap<>();
        for (Map.Entry<String, NodeConnection> entry : clusterState.getAllNodes().entrySet()) {
            if (entry.getValue().isAlive()) {
                Map<String, String> data = dumpNode(entry.getValue());
                if (data != null) {
                    result.put(entry.getKey(), data);
                }
            }
        }
        return result;
    }

    private Map<String, String> dumpNode(NodeConnection conn) {
        try {
            ProtocolMessage req = ProtocolMessage.builder()
                    .requestId(UUID.randomUUID().toString())
                    .type(MessageType.SHARD_DUMP)
                    .build();
            ProtocolMessage resp = conn.sendRequest(req);
            if (Status.OK == resp.getStatus()) {
                return resp.getData() != null ? resp.getData() : Collections.emptyMap();
            }
        } catch (IOException e) {
            log.warn("Failed to dump from {}: {}", conn.getNodeId(), e.getMessage());
        }
        return null;
    }

    private MigrationResult executeMoves(Map<String, Map<String, String>> nodeData, long startTime) {
        int total = 0;
        int moved = 0;
        for (Map.Entry<String, Map<String, String>> nodeEntry : nodeData.entrySet()) {
            String currentId = nodeEntry.getKey();
            for (Map.Entry<String, String> kv : nodeEntry.getValue().entrySet()) {
                total++;
                String targetId = clusterState.getNodeForKey(kv.getKey());
                if (targetId != null && !targetId.equals(currentId)) {
                    if (moveKey(kv.getKey(), kv.getValue(), currentId, targetId)) {
                        moved++;
                    }
                }
            }
        }
        return new MigrationResult(total, moved, System.currentTimeMillis() - startTime);
    }

    private boolean moveKey(String key, String value, String fromId, String toId) {
        if (!putKey(toId, key, value)) {
            return false;
        }
        NodeConnection from = clusterState.getConnection(fromId);
        if (from != null && from.isAlive()) {
            try {
                ProtocolMessage del = ProtocolMessage.builder()
                        .requestId(UUID.randomUUID().toString())
                        .type(MessageType.SHARD_DELETE)
                        .key(key)
                        .build();
                from.sendRequest(del);
            } catch (IOException e) {
                log.debug("DELETE failed during migration for key {}", key, e);
            }
        }
        return true;
    }

    private boolean putKey(String targetId, String key, String value) {
        NodeConnection target = clusterState.getConnection(targetId);
        if (target == null || !target.isAlive()) {
            return false;
        }
        try {
            ProtocolMessage put = ProtocolMessage.builder()
                    .requestId(UUID.randomUUID().toString())
                    .type(MessageType.SHARD_PUT)
                    .key(key)
                    .value(value)
                    .build();
            ProtocolMessage resp = target.sendRequest(put);
            return Status.OK == resp.getStatus();
        } catch (IOException e) {
            log.warn("PUT failed during migration for key {}", key, e);
            return false;
        }
    }
}
