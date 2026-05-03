package ru.arklual.sharding.protocol;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

public final class JsonLineCodec {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            .configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true);

    private JsonLineCodec() {
    }

    public static String encode(ProtocolMessage message) {
        try {
            return MAPPER.writeValueAsString(message) + "\n";
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to serialize message", e);
        }
    }

    public static ProtocolMessage decode(String line) {
        try {
            return MAPPER.readValue(line.trim(), ProtocolMessage.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to deserialize message: " + line, e);
        }
    }

    public static ObjectMapper getMapper() {
        return MAPPER;
    }
}
