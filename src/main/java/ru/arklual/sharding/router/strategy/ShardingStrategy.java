package ru.arklual.sharding.router.strategy;

import java.util.List;

public interface ShardingStrategy {


    String getNodeForKey(String key, List<String> activeNodeIds);

    String getName();
}
