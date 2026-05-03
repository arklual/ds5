package ru.arklual.sharding.protocol;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ProtocolMessage {

    private String requestId;
    private MessageType type;
    private Status status;

    private String key;
    private String value;

    private ErrorCode errorCode;
    private String message;

    private String nodeId;
    private String host;
    private Integer port;

    private String strategy;

    private Integer count;

    private List<String> boundaries;

    private List<String> keys;
    private Map<String, String> data;

    private Object clusterInfo;

    private Boolean force;
}
