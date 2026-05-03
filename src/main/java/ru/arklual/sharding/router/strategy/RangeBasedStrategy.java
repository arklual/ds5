package ru.arklual.sharding.router.strategy;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class RangeBasedStrategy implements ShardingStrategy {

    private volatile List<String> boundaries = Collections.emptyList();

    @Override
    public String getNodeForKey(String key, List<String> activeNodeIds) {
        if (activeNodeIds.isEmpty()) {
            return null;
        }
        List<String> snapshotBoundaries = boundaries;
        if (snapshotBoundaries.isEmpty()) {
            return activeNodeIds.getFirst();
        }

        List<String> sortedNodes = new ArrayList<>(activeNodeIds);
        Collections.sort(sortedNodes);

        if (snapshotBoundaries.size() != sortedNodes.size() - 1) {
            return sortedNodes.getFirst();
        }

        for (int i = 0; i < snapshotBoundaries.size(); i++) {
            if (key.compareTo(snapshotBoundaries.get(i)) < 0) {
                return sortedNodes.get(i);
            }
        }
        return sortedNodes.get(snapshotBoundaries.size());
    }

    public void setBoundaries(List<String> boundaries) {
        List<String> sorted = new ArrayList<>(boundaries);
        Collections.sort(sorted);
        this.boundaries = Collections.unmodifiableList(sorted);
    }

    public List<String> getBoundaries() {
        return boundaries;
    }

    @Override
    public String getName() {
        return "range";
    }
}
