package com.minikafka.common.protocol;

public record RequestFrame(ApiKey apiKey, short apiVersion, int correlationId, byte[] payload) {
    public RequestFrame {
        if(payload == null) {
            payload = new byte[0];
        }
        if(apiKey == null) {
            throw new IllegalArgumentException("apiKey must not be null");
        }
    }
}
