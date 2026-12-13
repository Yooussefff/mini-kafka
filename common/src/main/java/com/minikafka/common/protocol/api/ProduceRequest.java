package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public record ProduceRequest(String topic, List<ProduceRecord> records) {

    public byte[] toBytes() {
        int size = ProtocolBuffers.sizeOfString(topic) + Integer.BYTES;
        for (ProduceRecord record : records) {
            size += Integer.BYTES + ProtocolBuffers.sizeOfBytes(record.key()) + ProtocolBuffers.sizeOfBytes(record.value());
        }

        ByteBuffer buffer = ByteBuffer.allocate(size);
        ProtocolBuffers.writeString(buffer, topic);
        buffer.putInt(records.size());
        for (ProduceRecord record : records) {
            buffer.putInt(record.partition());
            ProtocolBuffers.writeBytes(buffer, record.key());
            ProtocolBuffers.writeBytes(buffer, record.value());
        }
        return buffer.array();
    }

    public static ProduceRequest fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            String topic = ProtocolBuffers.readString(buffer);
            int count = ProtocolBuffers.readCount(buffer);
            List<ProduceRecord> records = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int partition = buffer.getInt();
                byte[] key = ProtocolBuffers.readBytes(buffer);
                byte[] value = ProtocolBuffers.readBytes(buffer);
                records.add(new ProduceRecord(partition, key, value));
            }
            ProtocolBuffers.ensureFullyRead(buffer);
            return new ProduceRequest(topic, records);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated ProduceRequest", e);
        }
    }
}
