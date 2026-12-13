package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

public record CreateTopicRequest(String topic, int numPartitions, long retentionMs, long retentionBytes) {

    public byte[] toBytes() {
        int size = ProtocolBuffers.sizeOfString(topic) + Integer.BYTES + Long.BYTES + Long.BYTES;
        ByteBuffer buffer = ByteBuffer.allocate(size);
        ProtocolBuffers.writeString(buffer, topic);
        buffer.putInt(numPartitions);
        buffer.putLong(retentionMs);
        buffer.putLong(retentionBytes);
        return buffer.array();
    }

    public static CreateTopicRequest fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            String topic = ProtocolBuffers.readString(buffer);
            int numPartitions = buffer.getInt();
            long retentionMs = buffer.getLong();
            long retentionBytes = buffer.getLong();
            ProtocolBuffers.ensureFullyRead(buffer);
            return new CreateTopicRequest(topic, numPartitions, retentionMs, retentionBytes);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated CreateTopicRequest", e);
        }
    }
}
