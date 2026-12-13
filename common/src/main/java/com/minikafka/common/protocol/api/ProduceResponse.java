package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public record ProduceResponse(List<ProduceResult> results) {

    public byte[] toBytes() {
        int size = Integer.BYTES + results.size() * (Integer.BYTES + Long.BYTES);
        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.putInt(results.size());
        for (ProduceResult result : results) {
            buffer.putInt(result.partition());
            buffer.putLong(result.offset());
        }
        return buffer.array();
    }

    public static ProduceResponse fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            int count = ProtocolBuffers.readCount(buffer);
            List<ProduceResult> results = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int partition = buffer.getInt();
                long offset = buffer.getLong();
                results.add(new ProduceResult(partition, offset));
            }
            ProtocolBuffers.ensureFullyRead(buffer);
            return new ProduceResponse(results);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated ProduceResponse", e);
        }
    }
}
