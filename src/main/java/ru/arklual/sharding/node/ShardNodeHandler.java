package ru.arklual.sharding.node;

import lombok.extern.slf4j.Slf4j;
import ru.arklual.sharding.protocol.ErrorCode;
import ru.arklual.sharding.protocol.MessageType;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;

import java.util.List;
import java.util.Map;

@Slf4j
public class ShardNodeHandler {

    private final InMemoryStore store;
    private final String nodeId;

    public ShardNodeHandler(String nodeId) {
        this.nodeId = nodeId;
        this.store = new InMemoryStore();
    }

    public ProtocolMessage handle(ProtocolMessage request) {
        MessageType type = request.getType();
        if (type == null) {
            return errorResponse(request.getRequestId(), ErrorCode.BAD_REQUEST, "Missing or unknown type");
        }

        return switch (type) {
            case SHARD_PUT -> handlePut(request);
            case SHARD_GET -> handleGet(request);
            case SHARD_DELETE -> handleDelete(request);
            case SHARD_GET_KEYS -> handleGetKeys(request);
            case SHARD_DUMP -> handleDump(request);
            default -> errorResponse(request.getRequestId(), ErrorCode.BAD_REQUEST, "Unsupported type: " + type);
        };
    }

    private ProtocolMessage handlePut(ProtocolMessage request) {
        if (request.getKey() == null || request.getKey().isBlank()) {
            return errorResponse(request.getRequestId(), ErrorCode.BAD_REQUEST, "Key is required");
        }
        store.put(request.getKey(), request.getValue());
        log.debug("[{}] PUT {} = {}", nodeId, request.getKey(), request.getValue());
        return okResponse(request.getRequestId());
    }

    private ProtocolMessage handleGet(ProtocolMessage request) {
        if (request.getKey() == null || request.getKey().isBlank()) {
            return errorResponse(request.getRequestId(), ErrorCode.BAD_REQUEST, "Key is required");
        }
        String value = store.get(request.getKey());
        if (value == null) {
            return errorResponse(request.getRequestId(), ErrorCode.KEY_NOT_FOUND, "Key not found: " + request.getKey());
        }
        return ProtocolMessage.builder()
                .requestId(request.getRequestId())
                .status(Status.OK)
                .value(value)
                .build();
    }

    private ProtocolMessage handleDelete(ProtocolMessage request) {
        if (request.getKey() == null || request.getKey().isBlank()) {
            return errorResponse(request.getRequestId(), ErrorCode.BAD_REQUEST, "Key is required");
        }
        boolean deleted = store.delete(request.getKey());
        if (!deleted) {
            return errorResponse(request.getRequestId(), ErrorCode.KEY_NOT_FOUND, "Key not found: " + request.getKey());
        }
        return okResponse(request.getRequestId());
    }

    private ProtocolMessage handleGetKeys(ProtocolMessage request) {
        List<String> keys = store.getKeys();
        return ProtocolMessage.builder()
                .requestId(request.getRequestId())
                .status(Status.OK)
                .keys(keys)
                .build();
    }

    private ProtocolMessage handleDump(ProtocolMessage request) {
        Map<String, String> data = store.dump();
        return ProtocolMessage.builder()
                .requestId(request.getRequestId())
                .status(Status.OK)
                .data(data)
                .build();
    }

    private ProtocolMessage okResponse(String requestId) {
        return ProtocolMessage.builder()
                .requestId(requestId)
                .status(Status.OK)
                .build();
    }

    private ProtocolMessage errorResponse(String requestId, ErrorCode errorCode) {
        return errorResponse(requestId, errorCode, errorCode.getDefaultMessage());
    }

    private ProtocolMessage errorResponse(String requestId, ErrorCode errorCode, String message) {
        return ProtocolMessage.builder()
                .requestId(requestId)
                .status(Status.ERROR)
                .errorCode(errorCode)
                .message(message)
                .build();
    }
}
