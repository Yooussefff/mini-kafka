package com.minikafka.common.protocol;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class ProtocolBuffers {

    public static void writeString(ByteBuffer buffer, String value) {
        if (value == null) {
            throw new IllegalArgumentException("String must not be null");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        buffer.putShort((short) bytes.length);
        buffer.put(bytes);
    }

    public static String readString(ByteBuffer buffer) {
        short length = buffer.getShort();
        if (length < 0) {
            throw new InvalidPayloadException("Negative string length: " + length);
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static int sizeOfString(String value) {
        return Short.BYTES + value.getBytes(StandardCharsets.UTF_8).length;
    }

    public static void writeBytes(ByteBuffer buffer, byte[] value) {
        if (value == null) {
            buffer.putInt(-1);
            return;
        }
        buffer.putInt(value.length);
        buffer.put(value);
    }

    public static byte[] readBytes(ByteBuffer buffer) {
        int length = buffer.getInt();
        if (length == -1) {
            return null;
        }
        if (length < 0) {
            throw new InvalidPayloadException("Negative bytes length: " + length);
        }
        if (length > buffer.remaining()) {
            throw new BufferUnderflowException();
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    public static int sizeOfBytes(byte[] value) {
        return value == null ? Integer.BYTES : Integer.BYTES + value.length;
    }

    public static int readCount(ByteBuffer buffer) {
        int count = buffer.getInt();
        if (count < 0) {
            throw new InvalidPayloadException("Negative array count: " + count);
        }
        return count;
    }

    public static void ensureFullyRead(ByteBuffer buffer) {
        if (buffer.hasRemaining()) {
            throw new InvalidPayloadException(buffer.remaining() + " unexpected bytes after payload");
        }
    }
}
