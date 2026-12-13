package com.minikafka.broker.message;

import com.minikafka.broker.exception.CorruptMessageException;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.zip.CRC32C;

public final class MessageCodec {
    private static final int OFFSET_BYTES = Long.BYTES;
    private static final int TIMESTAMP_BYTES = Long.BYTES;
    private static final int LENGTH_BYTES = Integer.BYTES;
    private static final int CRC_BYTES = Integer.BYTES;
    private static final int KEY_BYTES = Integer.BYTES;
    public static final int MIN_MESSAGE_SIZE = CRC_BYTES + OFFSET_BYTES + TIMESTAMP_BYTES + LENGTH_BYTES + KEY_BYTES;


    public static ByteBuffer encode(Message message) {
        ByteBuffer body = encodeBody(message);
        int crcValue = crcOf(body.duplicate());

        ByteBuffer buffer = ByteBuffer.allocate(LENGTH_BYTES + CRC_BYTES + body.remaining());
        buffer.putInt(CRC_BYTES + body.remaining());
        buffer.putInt(crcValue);
        buffer.put(body);
        return buffer.flip();
    }


    public static Message decode(ByteBuffer buffer) {
        int crcValue = buffer.getInt();

        if(crcValue != crcOf(buffer.duplicate())) {
            throw new CorruptMessageException();
        }

        long offset = buffer.getLong();
        Instant timestamp = Instant.ofEpochMilli(buffer.getLong());
        int keyLength = buffer.getInt();
        byte[] key = null;
        if (keyLength >= 0) {
            key = new byte[keyLength];
            buffer.get(key);
        }
        int valueLength = buffer.getInt();
        byte[] value = new byte[valueLength];
        buffer.get(value);

        return new Message(offset, value, timestamp, key);
    }


    private static int crcOf(ByteBuffer buffer) {
        CRC32C crc = new CRC32C();
        crc.update(buffer);
        return (int) crc.getValue();
    }

    private static ByteBuffer encodeBody(Message message) {
        int keyLength = message.key() != null ? message.key().length : 0;
        ByteBuffer body = ByteBuffer.allocate(OFFSET_BYTES + TIMESTAMP_BYTES + KEY_BYTES + keyLength + LENGTH_BYTES + message.value().length);
        body.putLong(message.offset());
        body.putLong(message.timestamp().toEpochMilli());
        if (message.key() == null) {
            body.putInt(-1);
        } else {
            body.putInt(message.key().length);
            body.put(message.key());
        }
        body.putInt(message.value().length);
        body.put(message.value());
        return body.flip();
    }
}
