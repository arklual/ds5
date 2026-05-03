package ru.arklual.sharding.router.strategy;

import ru.arklual.sharding.protocol.HashUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class HashModNStrategy implements ShardingStrategy {

    @Override
    public String getNodeForKey(String key, List<String> activeNodeIds) {
        if (activeNodeIds.isEmpty()) {
            return null;
        }

        List<String> sortedNodes = new ArrayList<>(activeNodeIds);
        Collections.sort(sortedNodes);

        long hash = HashUtils.positiveHash(key);
        int index = (int) (hash % sortedNodes.size());
        return sortedNodes.get(index);
    }

    @Override
    public String getName() {
        return "hash_mod_n";
    }
}
