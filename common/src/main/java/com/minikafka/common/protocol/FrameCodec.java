package com.minikafka.common.protocol;

import java.nio.ByteBuffer;
import java.util.Optional;

public class FrameCodec {
    public static final int SIZE_FIELD_LENGTH = 4;
    public static final int REQUEST_HEADER_SIZE = 8;
    public static final int RESPONSE_HEADER_SIZE = 6;
    public static final int MAX_FRAME_SIZE = 10 * 1024 * 1024;

    public static ByteBuffer encodeRequest(RequestFrame frame) {
        int size = REQUEST_HEADER_SIZE + frame.payload().length;
        ByteBuffer buffer = ByteBuffer.allocate(SIZE_FIELD_LENGTH + size);
        buffer.putInt(size);
        buffer.putShort(frame.apiKey().getCode());
        buffer.putShort(frame.apiVersion());
        buffer.putInt(frame.correlationId());
        buffer.put(frame.payload());
        buffer.flip();
        return buffer;
    }

    public static Optional<RequestFrame> decodeRequest(ByteBuffer buffer) {
        if (!hasCompleteFrame(buffer, REQUEST_HEADER_SIZE)) {
            return Optional.empty();
        }

        int size = buffer.getInt();
        short apiKeyCode = buffer.getShort();
        short apiVersion = buffer.getShort();
        int correlationId = buffer.getInt();
        byte[] payload = new byte[size - REQUEST_HEADER_SIZE];
        buffer.get(payload);

        return Optional.of(new RequestFrame(ApiKey.fromCode(apiKeyCode), apiVersion, correlationId, payload));
    }

    public static ByteBuffer encodeResponse(ResponseFrame frame) {
        int size = RESPONSE_HEADER_SIZE + frame.payload().length;
        ByteBuffer buffer = ByteBuffer.allocate(SIZE_FIELD_LENGTH + size);
        buffer.putInt(size);
        buffer.putInt(frame.correlationId());
        buffer.putShort(frame.errorCode().getCode());
        buffer.put(frame.payload());
        buffer.flip();
        return buffer;
    }

    public static Optional<ResponseFrame> decodeResponse(ByteBuffer buffer) {
        if (!hasCompleteFrame(buffer, RESPONSE_HEADER_SIZE)) {
            return Optional.empty();
        }

        int size = buffer.getInt();
        int correlationId = buffer.getInt();
        short errorCode = buffer.getShort();
        byte[] payload = new byte[size - RESPONSE_HEADER_SIZE];
        buffer.get(payload);

        return Optional.of(new ResponseFrame(correlationId, ErrorCode.fromCode(errorCode), payload));
    }

    private static boolean hasCompleteFrame(ByteBuffer buffer, int headerSize) {
        if (buffer.remaining() < SIZE_FIELD_LENGTH) {
            return false;
        }

        int size = buffer.getInt(buffer.position());

        if (size < headerSize || size > MAX_FRAME_SIZE) {
            throw new InvalidFrameException(size);
        }

        return buffer.remaining() >= SIZE_FIELD_LENGTH + size;
    }
}