package ru.arklual.sharding.router.strategy;

import ru.arklual.sharding.protocol.HashUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class ConsistentHashingStrategy implements ShardingStrategy {

    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Map<String, List<Long>> nodeToTokens = new HashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final Lock readLock = lock.readLock();
    private final Lock writeLock = lock.writeLock();
    private int vnodeCount = 3;

    @Override
    public String getNodeForKey(String key, List<String> activeNodeIds) {
        readLock.lock();
        try {
            if (ring.isEmpty()) {
                return null;
            }
            long hash = HashUtils.hash(key);
            Map.Entry<Long, String> entry = ring.ceilingEntry(hash);
            if (entry == null) {
                entry = ring.firstEntry();
            }
            return entry.getValue();
        } finally {
            readLock.unlock();
        }
    }

    public void addNode(String nodeId) {
        writeLock.lock();
        try {
            addNodeInternal(nodeId);
        } finally {
            writeLock.unlock();
        }
    }

    public void removeNode(String nodeId) {
        writeLock.lock();
        try {
            List<Long> tokens = nodeToTokens.remove(nodeId);
            if (tokens != null) {
                for (Long token : tokens) {
                    ring.remove(token);
                }
            }
        } finally {
            writeLock.unlock();
        }
    }

    public void rebuildRing(int newVnodeCount) {
        writeLock.lock();
        try {
            this.vnodeCount = newVnodeCount;
            Set<String> existingNodes = new HashSet<>(nodeToTokens.keySet());
            ring.clear();
            nodeToTokens.clear();
            for (String nodeId : existingNodes) {
                addNodeInternal(nodeId);
            }
        } finally {
            writeLock.unlock();
        }
    }

    public int getVnodeCount() {
        readLock.lock();
        try {
            return vnodeCount;
        } finally {
            readLock.unlock();
        }
    }

    public Map<Long, String> getRingSnapshot() {
        readLock.lock();
        try {
            return new TreeMap<>(ring);
        } finally {
            readLock.unlock();
        }
    }

    public Map<String, List<Long>> getNodeToTokensSnapshot() {
        readLock.lock();
        try {
            Map<String, List<Long>> snapshot = new HashMap<>();
            for (Map.Entry<String, List<Long>> entry : nodeToTokens.entrySet()) {
                snapshot.put(entry.getKey(), new ArrayList<>(entry.getValue()));
            }
            return snapshot;
        } finally {
            readLock.unlock();
        }
    }

    public boolean hasNode(String nodeId) {
        readLock.lock();
        try {
            return nodeToTokens.containsKey(nodeId);
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public String getName() {
        return "consistent_hashing";
    }

    private void addNodeInternal(String nodeId) {
        if (nodeToTokens.containsKey(nodeId)) {
            return;
        }
        List<Long> tokens = new ArrayList<>();
        for (int i = 0; i < vnodeCount; i++) {
            long token = HashUtils.hash(nodeId + "#" + i);
            ring.put(token, nodeId);
            tokens.add(token);
        }
        nodeToTokens.put(nodeId, tokens);
    }
}
