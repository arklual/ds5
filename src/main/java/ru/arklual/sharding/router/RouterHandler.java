package ru.arklual.sharding.router;

import lombok.extern.slf4j.Slf4j;
import ru.arklual.sharding.protocol.ErrorCode;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;
import ru.arklual.sharding.router.strategy.ConsistentHashingStrategy;
import ru.arklual.sharding.router.strategy.RangeBasedStrategy;

import java.io.IOException;
import java.util.*;

@Slf4j
public class RouterHandler {

    private final ClusterState clusterState;
    private final MigrationService migrationService;

    public RouterHandler(ClusterState clusterState) {
        this.clusterState = clusterState;
        this.migrationService = new MigrationService(clusterState);
    }

    public ProtocolMessage handle(ProtocolMessage request) {
        MessageType type = request.getType();
        if (type == null) {
            return error(request, ErrorCode.BAD_REQUEST, "Missing or unknown type");
        }
        try {
            return switch (type) {
                case CLIENT_PUT -> handleClientPut(request);
                case CLIENT_GET -> handleClientGet(request);
                case CLIENT_DELETE -> handleClientDelete(request);
                case ADD_NODE -> handleAddNode(request);
                case REMOVE_NODE -> handleRemoveNode(request);
                case LIST_NODES -> handleListNodes(request);
                case SET_STRATEGY -> handleSetStrategy(request);
                case SET_VNODES -> handleSetVnodes(request);
                case SET_RANGES -> handleSetRanges(request);
                case MIGRATE_DATA -> handleMigrateData(request);
                case CLUSTER_INFO -> handleClusterInfo(request);
                case CLUSTER_DUMP -> handleClusterDump(request);
                case DUMP_NODE -> handleDumpNode(request);
                case STATS -> handleStats(request);
                case RING_INFO -> handleRingInfo(request);
                default -> error(request, ErrorCode.BAD_REQUEST, "Unsupported type: " + type);
            };
        } catch (Exception e) {
            log.error("Error handling {}", type, e);
            return error(request, ErrorCode.BAD_REQUEST, "Internal error: " + e.getMessage());
        }
    }

    private ProtocolMessage handleClientPut(ProtocolMessage req) {
        String validation = validateKey(req.getKey());
        if (validation != null) {
            return error(req, ErrorCode.BAD_REQUEST, validation);
        }
        if (req.getValue() == null) {
            return error(req, ErrorCode.BAD_REQUEST, "Value is required");
        }
        return forwardToShard(req, MessageType.SHARD_PUT, req.getKey(), req.getValue());
    }

    private ProtocolMessage handleClientGet(ProtocolMessage req) {
        String validation = validateKey(req.getKey());
        if (validation != null) {
            return error(req, ErrorCode.BAD_REQUEST, validation);
        }
        return forwardToShard(req, MessageType.SHARD_GET, req.getKey(), null);
    }

    private ProtocolMessage handleClientDelete(ProtocolMessage req) {
        String validation = validateKey(req.getKey());
        if (validation != null) {
            return error(req, ErrorCode.BAD_REQUEST, validation);
        }
        return forwardToShard(req, MessageType.SHARD_DELETE, req.getKey(), null);
    }

    private ProtocolMessage forwardToShard(ProtocolMessage req, MessageType shardType, String key, String value) {
        if (clusterState.getAllNodes().isEmpty()) {
            return error(req, ErrorCode.NO_AVAILABLE_NODES, "No nodes registered");
        }
        String targetId = clusterState.getNodeForKey(key);
        if (targetId == null) {
            return error(req, ErrorCode.NO_AVAILABLE_NODES, "No node for key: " + key);
        }
        NodeConnection conn = clusterState.getConnection(targetId);
        if (conn == null || !conn.isAlive()) {
            return error(req, ErrorCode.NODE_UNAVAILABLE, "Target node unavailable: " + targetId);
        }
        try {
            ProtocolMessage shardReq = ProtocolMessage.builder()
                    .requestId(req.getRequestId())
                    .type(shardType)
                    .key(key)
                    .value(value)
                    .build();
            ProtocolMessage resp = conn.sendRequest(shardReq);
            if (resp.getNodeId() == null) {
                resp.setNodeId(targetId);
            }
            return resp;
        } catch (IOException e) {
            conn.setAlive(false);
            return error(req, ErrorCode.NODE_UNAVAILABLE, "Failed to reach " + targetId + ": " + e.getMessage());
        }
    }

    private ProtocolMessage handleAddNode(ProtocolMessage req) {
        if (req.getNodeId() == null || req.getHost() == null || req.getPort() == null) {
            return error(req, ErrorCode.BAD_REQUEST, "nodeId, host, port required");
        }
        if (clusterState.getConnection(req.getNodeId()) != null) {
            return error(req, ErrorCode.BAD_REQUEST, "Node already exists: " + req.getNodeId());
        }

        NodeConnection conn = new NodeConnection(req.getNodeId(), req.getHost(), req.getPort());
        try {
            conn.connect();
        } catch (IOException e) {
            return error(req, ErrorCode.NODE_UNAVAILABLE, "Cannot connect to node: " + e.getMessage());
        }

        clearNodeStore(conn);
        clusterState.addNode(req.getNodeId(), conn);
        String strategy = clusterState.getActiveStrategy().getName();

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("nodeId", req.getNodeId());
        info.put("strategy", strategy);

        if ("hash_mod_n".equals(strategy) || "consistent_hashing".equals(strategy)) {
            MigrationResult result = migrationService.migrateAll();
            info.put("totalKeys", result.totalKeys());
            info.put("migrated", result.movedKeys());
            info.put("timeMs", result.timeMs());
        }

        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleRemoveNode(ProtocolMessage req) {
        if (req.getNodeId() == null) {
            return error(req, ErrorCode.BAD_REQUEST, "nodeId required");
        }
        NodeConnection conn = clusterState.getConnection(req.getNodeId());
        if (conn == null) {
            return error(req, ErrorCode.BAD_REQUEST, "Node not found: " + req.getNodeId());
        }
        String strategy = clusterState.getActiveStrategy().getName();

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("nodeId", req.getNodeId());
        info.put("strategy", strategy);

        MigrationResult result;
        switch (strategy) {
            case "consistent_hashing" -> result = migrationService.migrateOffNode(req.getNodeId());
            case "hash_mod_n" -> result = migrationService.removeAndRebalance(req.getNodeId());
            default -> {
                clusterState.removeNode(req.getNodeId());
                result = new MigrationResult(0, 0, 0);
            }
        }

        conn.close();
        info.put("totalKeys", result.totalKeys());
        info.put("migrated", result.movedKeys());
        info.put("timeMs", result.timeMs());

        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleListNodes(ProtocolMessage req) {
        List<Map<String, Object>> nodesList = new ArrayList<>();
        for (Map.Entry<String, NodeConnection> entry : clusterState.getAllNodes().entrySet()) {
            NodeConnection c = entry.getValue();
            Map<String, Object> nodeInfo = new LinkedHashMap<>();
            nodeInfo.put("nodeId", c.getNodeId());
            nodeInfo.put("host", c.getHost());
            nodeInfo.put("port", c.getPort());
            nodeInfo.put("alive", c.isAlive());
            nodesList.add(nodeInfo);
        }
        nodesList.sort(Comparator.comparing(m -> (String) m.get("nodeId")));
        return ok(req).clusterInfo(nodesList).build();
    }


    private ProtocolMessage handleSetStrategy(ProtocolMessage req) {
        if (req.getStrategy() == null) {
            return error(req, ErrorCode.BAD_REQUEST, "strategy required");
        }
        boolean force = Boolean.TRUE.equals(req.getForce());
        if (!force) {
            int totalKeys = countAllKeys();
            if (totalKeys > 0) {
                return error(req, ErrorCode.INVALID_CONFIG,
                        "Cannot switch strategy with non-empty store. Use --force (data will be lost). Current keys: " + totalKeys);
            }
        }
        try {
            clusterState.setStrategy(req.getStrategy());
            if (force) {
                clearAllNodes();
            }
            return ok(req).strategy(req.getStrategy()).build();
        } catch (IllegalArgumentException e) {
            return error(req, ErrorCode.INVALID_CONFIG, e.getMessage());
        }
    }

    private ProtocolMessage handleSetVnodes(ProtocolMessage req) {
        if (req.getCount() == null || req.getCount() < 1) {
            return error(req, ErrorCode.INVALID_CONFIG, "count must be >= 1");
        }
        if (!(clusterState.getActiveStrategy() instanceof ConsistentHashingStrategy chs)) {
            return error(req, ErrorCode.INVALID_CONFIG, "setVnodes only works with consistent_hashing strategy");
        }

        Map<String, Map<String, String>> snapshot = snapshotAll();
        chs.rebuildRing(req.getCount());
        MigrationResult result = migrationService.migrateAll();

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("vnodeCount", req.getCount());
        info.put("totalKeys", result.totalKeys());
        info.put("migrated", result.movedKeys());
        info.put("timeMs", result.timeMs());
        info.put("snapshotSize", snapshot.values().stream().mapToInt(Map::size).sum());

        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleSetRanges(ProtocolMessage req) {
        if (req.getBoundaries() == null) {
            return error(req, ErrorCode.INVALID_CONFIG, "boundaries required");
        }
        int nodeCount = clusterState.getAllNodeIds().size();
        if (nodeCount == 0) {
            return error(req, ErrorCode.INVALID_CONFIG, "No nodes registered");
        }
        if (req.getBoundaries().size() != nodeCount - 1) {
            return error(req, ErrorCode.INVALID_CONFIG,
                    "Number of boundaries must equal nodeCount - 1 (got " + req.getBoundaries().size()
                            + ", expected " + (nodeCount - 1) + ")");
        }
        if (!(clusterState.getActiveStrategy() instanceof RangeBasedStrategy rbs)) {
            return error(req, ErrorCode.INVALID_CONFIG, "setRanges only works with range strategy");
        }
        rbs.setBoundaries(req.getBoundaries());

        return ok(req).boundaries(rbs.getBoundaries()).build();
    }

    private ProtocolMessage handleMigrateData(ProtocolMessage req) {
        MigrationResult result = migrationService.migrateAll();
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("totalKeys", result.totalKeys());
        info.put("migrated", result.movedKeys());
        info.put("timeMs", result.timeMs());
        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleClusterInfo(ProtocolMessage req) {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("strategy", clusterState.getActiveStrategy().getName());

        List<Map<String, Object>> nodesList = new ArrayList<>();
        for (NodeConnection c : clusterState.getAllNodes().values()) {
            Map<String, Object> n = new LinkedHashMap<>();
            n.put("nodeId", c.getNodeId());
            n.put("host", c.getHost());
            n.put("port", c.getPort());
            n.put("alive", c.isAlive());
            nodesList.add(n);
        }
        nodesList.sort(Comparator.comparing(m -> (String) m.get("nodeId")));
        info.put("nodes", nodesList);

        if (clusterState.getActiveStrategy() instanceof ConsistentHashingStrategy chs) {
            info.put("vnodeCount", chs.getVnodeCount());
        }
        if (clusterState.getActiveStrategy() instanceof RangeBasedStrategy rbs) {
            info.put("boundaries", rbs.getBoundaries());
        }

        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleClusterDump(ProtocolMessage req) {
        Map<String, Map<String, String>> dump = snapshotAll();
        Map<String, Object> info = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, String>> e : dump.entrySet()) {
            Map<String, Object> nodeInfo = new LinkedHashMap<>();
            nodeInfo.put("keyCount", e.getValue().size());
            nodeInfo.put("data", e.getValue());
            info.put(e.getKey(), nodeInfo);
        }
        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleDumpNode(ProtocolMessage req) {
        if (req.getNodeId() == null) {
            return error(req, ErrorCode.BAD_REQUEST, "nodeId required");
        }
        NodeConnection conn = clusterState.getConnection(req.getNodeId());
        if (conn == null) {
            return error(req, ErrorCode.BAD_REQUEST, "Node not found: " + req.getNodeId());
        }
        if (!conn.isAlive()) {
            return error(req, ErrorCode.NODE_UNAVAILABLE, "Node is unavailable: " + req.getNodeId());
        }
        try {
            ProtocolMessage shardReq = ProtocolMessage.builder()
                    .requestId(req.getRequestId())
                    .type(MessageType.SHARD_DUMP)
                    .build();
            return conn.sendRequest(shardReq);
        } catch (IOException e) {
            conn.setAlive(false);
            return error(req, ErrorCode.NODE_UNAVAILABLE, e.getMessage());
        }
    }

    private ProtocolMessage handleStats(ProtocolMessage req) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (Map.Entry<String, NodeConnection> entry : clusterState.getAllNodes().entrySet()) {
            if (entry.getValue().isAlive()) {
                counts.put(entry.getKey(), countKeysOnNode(entry.getValue()));
            } else {
                counts.put(entry.getKey(), -1);
            }
        }
        int totalKeys = counts.values().stream().filter(v -> v >= 0).mapToInt(Integer::intValue).sum();
        int aliveCount = (int) counts.values().stream().filter(v -> v >= 0).count();
        double mean = aliveCount == 0 ? 0 : (double) totalKeys / aliveCount;
        double variance = 0;
        int max = 0;
        if (aliveCount > 0) {
            for (Integer v : counts.values()) {
                if (v < 0) continue;
                variance += (v - mean) * (v - mean);
                if (v > max) max = v;
            }
            variance /= aliveCount;
        }
        double stddev = Math.sqrt(variance);
        double stddevMean = mean == 0 ? 0 : stddev / mean;
        double maxAvgRatio = mean == 0 ? 0 : max / mean;

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("perNode", counts);
        info.put("totalKeys", totalKeys);
        info.put("aliveNodes", aliveCount);
        info.put("mean", round(mean));
        info.put("stddev", round(stddev));
        info.put("stddevOverMean", round(stddevMean));
        info.put("maxOverAvg", round(maxAvgRatio));

        return ok(req).clusterInfo(info).build();
    }

    private ProtocolMessage handleRingInfo(ProtocolMessage req) {
        if (!(clusterState.getActiveStrategy() instanceof ConsistentHashingStrategy chs)) {
            return error(req, ErrorCode.INVALID_CONFIG, "ringInfo only works with consistent_hashing strategy");
        }

        Map<Long, String> ring = chs.getRingSnapshot();
        List<Map<String, Object>> positions = new ArrayList<>();
        for (Map.Entry<Long, String> e : ring.entrySet()) {
            Map<String, Object> pos = new LinkedHashMap<>();
            pos.put("position", e.getKey());
            pos.put("nodeId", e.getValue());
            positions.add(pos);
        }

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("vnodeCount", chs.getVnodeCount());
        info.put("totalTokens", ring.size());
        info.put("positions", positions);
        info.put("nodeToTokens", chs.getNodeToTokensSnapshot());

        return ok(req).clusterInfo(info).build();
    }

    private int countKeysOnNode(NodeConnection conn) {
        try {
            ProtocolMessage req = ProtocolMessage.builder()
                    .requestId(UUID.randomUUID().toString())
                    .type(MessageType.SHARD_GET_KEYS)
                    .build();
            ProtocolMessage resp = conn.sendRequest(req);
            return resp.getKeys() != null ? resp.getKeys().size() : 0;
        } catch (IOException e) {
            conn.setAlive(false);
            return -1;
        }
    }

    private int countAllKeys() {
        int total = 0;
        for (NodeConnection c : clusterState.getAllNodes().values()) {
            if (c.isAlive()) {
                int n = countKeysOnNode(c);
                if (n > 0) total += n;
            }
        }
        return total;
    }

    private Map<String, Map<String, String>> snapshotAll() {
        Map<String, Map<String, String>> result = new LinkedHashMap<>();
        for (Map.Entry<String, NodeConnection> entry : clusterState.getAllNodes().entrySet()) {
            if (!entry.getValue().isAlive()) {
                result.put(entry.getKey(), Collections.emptyMap());
                continue;
            }
            try {
                ProtocolMessage req = ProtocolMessage.builder()
                        .requestId(UUID.randomUUID().toString())
                        .type(MessageType.SHARD_DUMP)
                        .build();
                ProtocolMessage resp = entry.getValue().sendRequest(req);
                result.put(entry.getKey(), resp.getData() != null ? resp.getData() : Collections.emptyMap());
            } catch (IOException e) {
                entry.getValue().setAlive(false);
                result.put(entry.getKey(), Collections.emptyMap());
            }
        }
        return result;
    }

    private void clearAllNodes() {
        for (NodeConnection c : clusterState.getAllNodes().values()) {
            if (c.isAlive()) {
                clearNodeStore(c);
            }
        }
    }

    private void clearNodeStore(NodeConnection conn) {
        try {
            ProtocolMessage dump = ProtocolMessage.builder()
                    .requestId(UUID.randomUUID().toString())
                    .type(MessageType.SHARD_DUMP)
                    .build();
            ProtocolMessage resp = conn.sendRequest(dump);
            if (resp.getData() != null) {
                for (String key : resp.getData().keySet()) {
                    ProtocolMessage del = ProtocolMessage.builder()
                            .requestId(UUID.randomUUID().toString())
                            .type(MessageType.SHARD_DELETE)
                            .key(key)
                            .build();
                    conn.sendRequest(del);
                }
            }
        } catch (IOException e) {
            log.warn("Failed to clear node {}", conn.getNodeId(), e);
        }
    }

    private String validateKey(String key) {
        if (key == null || key.isBlank()) {
            return "Key must be non-empty";
        }
        if (key.contains(" ")) {
            return "Key must not contain spaces";
        }
        return null;
    }

    private ProtocolMessage error(ProtocolMessage req, ErrorCode code) {
        return error(req, code, code.getDefaultMessage());
    }

    private ProtocolMessage error(ProtocolMessage req, ErrorCode code, String message) {
        return ProtocolMessage.builder()
                .requestId(req != null ? req.getRequestId() : null)
                .status(Status.ERROR)
                .errorCode(code)
                .message(message)
                .build();
    }

    private ProtocolMessage.ProtocolMessageBuilder ok(ProtocolMessage req) {
        return ProtocolMessage.builder()
                .requestId(req != null ? req.getRequestId() : null)
                .status(Status.OK);
    }

    private double round(double v) {
        return Math.round(v * 10000.0) / 10000.0;
    }
}
