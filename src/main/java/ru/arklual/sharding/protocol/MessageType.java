package ru.arklual.sharding.protocol;

public enum MessageType {

    CLIENT_PUT,
    CLIENT_GET,
    CLIENT_DELETE,

    SHARD_PUT,
    SHARD_GET,
    SHARD_DELETE,
    SHARD_GET_KEYS,
    SHARD_DUMP,

    ADD_NODE,
    REMOVE_NODE,
    LIST_NODES,
    SET_STRATEGY,
    SET_VNODES,
    SET_RANGES,
    MIGRATE_DATA,

    CLUSTER_INFO,
    CLUSTER_DUMP,
    DUMP_NODE,
    STATS,
    RING_INFO
}
