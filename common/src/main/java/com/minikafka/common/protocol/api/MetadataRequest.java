package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public record MetadataRequest(List<String> topics) {

    public byte[] toBytes() {
        int size = Integer.BYTES;
        for (String topic : topics) {
            size += ProtocolBuffers.sizeOfString(topic);
        }

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.putInt(topics.size());
        for (String topic : topics) {
            ProtocolBuffers.writeString(buffer, topic);
        }
        return buffer.array();
    }

    public static MetadataRequest fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            int count = ProtocolBuffers.readCount(buffer);
            List<String> topics = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                topics.add(ProtocolBuffers.readString(buffer));
            }
            ProtocolBuffers.ensureFullyRead(buffer);
            return new MetadataRequest(topics);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated MetadataRequest", e);
        }
    }
}
