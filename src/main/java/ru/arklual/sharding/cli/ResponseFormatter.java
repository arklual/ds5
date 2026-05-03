package ru.arklual.sharding.cli;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.springframework.stereotype.Component;
import ru.arklual.sharding.protocol.ProtocolMessage;
import ru.arklual.sharding.protocol.Status;

@Component
public class ResponseFormatter {

    private final ObjectMapper prettyMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    public String formatResponse(ProtocolMessage response) {
        if (Status.ERROR == response.getStatus()) {
            return formatError(response);
        }
        return formatOk(response);
    }

    private String formatError(ProtocolMessage response) {
        return "ERROR [" + response.getErrorCode() + "]: "
                + (response.getMessage() != null ? response.getMessage() : "");
    }

    private String formatOk(ProtocolMessage response) {
        StringBuilder sb = new StringBuilder("OK");
        if (response.getValue() != null) {
            sb.append("\nvalue: ").append(response.getValue());
        }
        if (response.getClusterInfo() != null) {
            sb.append("\n").append(prettyJson(response.getClusterInfo()));
        }
        return sb.toString();
    }

    private String prettyJson(Object value) {
        try {
            return prettyMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            return value.toString();
        }
    }
}
