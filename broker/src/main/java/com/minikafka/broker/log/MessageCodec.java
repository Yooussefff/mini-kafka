package com.minikafka.broker.log;

import java.nio.ByteBuffer;
import java.time.Instant;

public final class MessageCodec {
    private static final int OFFSET_BYTES = Long.BYTES;
    private static final int TIMESTAMP_BYTES = Long.BYTES;
    private static final int LENGTH_BYTES = Integer.BYTES;
    private static final int HEADER_BYTES = OFFSET_BYTES + TIMESTAMP_BYTES + LENGTH_BYTES;

    public static ByteBuffer encode(Message message) {

        int size = HEADER_BYTES + message.value().length;
        ByteBuffer buffer = ByteBuffer.allocate(LENGTH_BYTES + size);
        buffer.putInt(size);
        buffer.putLong(message.offset());
        buffer.putLong(message.timestamp().toEpochMilli());
        buffer.putInt(message.value().length);
        buffer.put(message.value());

        return buffer.flip();
    }


    public static Message decode(ByteBuffer buffer) {

        long offset = buffer.getLong();
        Instant timestamp = Instant.ofEpochSecond(buffer.getLong());
        int length = buffer.getInt();
        byte[] value = new byte[length];
        buffer.get(value);

        return new Message(offset, value, timestamp);
    }
}
