package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

public record ListOffsetsRequest(String topic, int partition) {

    public byte[] toBytes() {
        int size = ProtocolBuffers.sizeOfString(topic) + Integer.BYTES;
        ByteBuffer buffer = ByteBuffer.allocate(size);
        ProtocolBuffers.writeString(buffer, topic);
        buffer.putInt(partition);
        return buffer.array();
    }

    public static ListOffsetsRequest fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            String topic = ProtocolBuffers.readString(buffer);
            int partition = buffer.getInt();
            ProtocolBuffers.ensureFullyRead(buffer);
            return new ListOffsetsRequest(topic, partition);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated ListOffsetsRequest", e);
        }
    }
}
