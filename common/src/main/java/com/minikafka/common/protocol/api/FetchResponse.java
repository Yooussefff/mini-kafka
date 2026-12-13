package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public record FetchResponse(List<FetchedRecord> records) {

    public byte[] toBytes() {
        int size = Integer.BYTES;
        for (FetchedRecord record : records) {
            size += Long.BYTES + Long.BYTES + ProtocolBuffers.sizeOfBytes(record.key()) + ProtocolBuffers.sizeOfBytes(record.value());
        }

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.putInt(records.size());
        for (FetchedRecord record : records) {
            buffer.putLong(record.offset());
            buffer.putLong(record.timestamp());
            ProtocolBuffers.writeBytes(buffer, record.key());
            ProtocolBuffers.writeBytes(buffer, record.value());
        }
        return buffer.array();
    }

    public static FetchResponse fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            int count = ProtocolBuffers.readCount(buffer);
            List<FetchedRecord> records = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long offset = buffer.getLong();
                long timestamp = buffer.getLong();
                byte[] key = ProtocolBuffers.readBytes(buffer);
                byte[] value = ProtocolBuffers.readBytes(buffer);
                records.add(new FetchedRecord(offset, timestamp, key, value));
            }
            ProtocolBuffers.ensureFullyRead(buffer);
            return new FetchResponse(records);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated FetchResponse", e);
        }
    }
}
