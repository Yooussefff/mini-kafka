package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.ProtocolBuffers;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

public record MetadataResponse(List<TopicMetadata> topics) {

    public byte[] toBytes() {
        int size = Integer.BYTES;
        for (TopicMetadata topic : topics) {
            size += ProtocolBuffers.sizeOfString(topic.name()) + Short.BYTES + Integer.BYTES;
        }

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.putInt(topics.size());
        for (TopicMetadata topic : topics) {
            ProtocolBuffers.writeString(buffer, topic.name());
            buffer.putShort(topic.errorCode().getCode());
            buffer.putInt(topic.partitionCount());
        }
        return buffer.array();
    }

    public static MetadataResponse fromBytes(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        try {
            int count = ProtocolBuffers.readCount(buffer);
            List<TopicMetadata> topics = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                String name = ProtocolBuffers.readString(buffer);
                ErrorCode errorCode = ErrorCode.fromCode(buffer.getShort());
                int partitionCount = buffer.getInt();
                topics.add(new TopicMetadata(name, errorCode, partitionCount));
            }
            ProtocolBuffers.ensureFullyRead(buffer);
            return new MetadataResponse(topics);
        } catch (BufferUnderflowException e) {
            throw new InvalidPayloadException("Truncated MetadataResponse", e);
        } catch (IllegalArgumentException e) {
            throw new InvalidPayloadException("Invalid MetadataResponse: " + e.getMessage(), e);
        }
    }
}
