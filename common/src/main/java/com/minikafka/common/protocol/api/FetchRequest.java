package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

public record FetchRequest(String topic, int partition, long offset, int maxMessages) {

    public byte[] toBytes() {
        int size = ProtocolBuffers.sizeOfString(topic) + Integer.BYTES + Long.BYTES + Integer.BYTES;
        ByteBuffer buffer = ByteBuffer.allocate(size);
        ProtocolBuffers.writeString(buffer, topic);
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(maxMessages);
        return buffer.array();
    }

    public static FetchRequest fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            String topic = ProtocolBuffers.readString(buffer);
            int partition = buffer.getInt();
            long offset = buffer.getLong();
            int maxMessages = buffer.getInt();
            ProtocolBuffers.ensureFullyRead(buffer);
            return new FetchRequest(topic, partition, offset, maxMessages);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated FetchRequest", e);
        }
    }
}
