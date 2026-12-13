package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.ByteBuffer;

public record CreateTopicResponse() {

    public byte[] toBytes() {
        return new byte[0];
    }

    public static CreateTopicResponse fromBytes(byte[] payload) {
        ProtocolBuffers.ensureFullyRead(ByteBuffer.wrap(payload));
        return new CreateTopicResponse();
    }
}
