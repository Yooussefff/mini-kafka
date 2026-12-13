package com.minikafka.common.protocol;

public record ResponseFrame(int correlationId, ErrorCode errorCode, byte[] payload) {
    public ResponseFrame {
        if(payload == null) {
            payload = new byte[0];
        }
        if(errorCode == null) {
            throw new IllegalArgumentException("errorCode must not be null");
        }
    }
}
