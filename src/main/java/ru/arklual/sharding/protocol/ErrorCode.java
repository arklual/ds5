package ru.arklual.sharding.protocol;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum ErrorCode {
    KEY_NOT_FOUND("Key not found"),
    NO_AVAILABLE_NODES("No available nodes"),
    INVALID_CONFIG("Invalid configuration"),
    BAD_REQUEST("Bad request"),
    NODE_UNAVAILABLE("Node unavailable");

    private final String defaultMessage;
}
