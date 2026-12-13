package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

public record ListOffsetsResponse(long earliestOffset, long latestOffset) {

    public byte[] toBytes() {
        ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES + Long.BYTES);
        buffer.putLong(earliestOffset);
        buffer.putLong(latestOffset);
        return buffer.array();
    }

    public static ListOffsetsResponse fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            long earliestOffset = buffer.getLong();
            long latestOffset = buffer.getLong();
            ProtocolBuffers.ensureFullyRead(buffer);
            return new ListOffsetsResponse(earliestOffset, latestOffset);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated ListOffsetsResponse", e);
        }
    }
}
