package com.minikafka.common.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtocolBuffersTest {

    @Test
    void stringRoundTrip() {
        ByteBuffer buffer = ByteBuffer.allocate(64);

        ProtocolBuffers.writeString(buffer, "orders");
        buffer.flip();

        assertThat(ProtocolBuffers.readString(buffer)).isEqualTo("orders");
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void arabicStringUsesUtf8ByteLength() {
        String arabic = "مرحبا بالعالم";
        int byteLength = arabic.getBytes(StandardCharsets.UTF_8).length;
        ByteBuffer buffer = ByteBuffer.allocate(64);

        ProtocolBuffers.writeString(buffer, arabic);
        buffer.flip();

        assertThat(byteLength).isNotEqualTo(arabic.length());
        assertThat(buffer.getShort(0)).isEqualTo((short) byteLength);
        assertThat(ProtocolBuffers.readString(buffer)).isEqualTo(arabic);
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void emptyStringRoundTrip() {
        ByteBuffer buffer = ByteBuffer.allocate(64);

        ProtocolBuffers.writeString(buffer, "");
        buffer.flip();

        assertThat(ProtocolBuffers.readString(buffer)).isEmpty();
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void writeStringThrowsOnNull() {
        ByteBuffer buffer = ByteBuffer.allocate(64);

        assertThatThrownBy(() -> ProtocolBuffers.writeString(buffer, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readStringThrowsOnNegativeLength() {
        ByteBuffer buffer = ByteBuffer.allocate(2).putShort((short) -1).flip();

        assertThatThrownBy(() -> ProtocolBuffers.readString(buffer))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void bytesRoundTrip() {
        byte[] value = {1, 2, 3, -128, 127};
        ByteBuffer buffer = ByteBuffer.allocate(64);

        ProtocolBuffers.writeBytes(buffer, value);
        buffer.flip();

        assertThat(ProtocolBuffers.readBytes(buffer)).isEqualTo(value);
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void nullBytesAreWrittenAsMinusOneAndReadBackAsNull() {
        ByteBuffer buffer = ByteBuffer.allocate(64);

        ProtocolBuffers.writeBytes(buffer, null);
        buffer.flip();

        assertThat(buffer.getInt(0)).isEqualTo(-1);
        assertThat(ProtocolBuffers.readBytes(buffer)).isNull();
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void emptyBytesAreReadBackAsEmptyNotNull() {
        ByteBuffer buffer = ByteBuffer.allocate(64);

        ProtocolBuffers.writeBytes(buffer, new byte[0]);
        buffer.flip();

        assertThat(ProtocolBuffers.readBytes(buffer)).isNotNull().isEmpty();
    }

    @Test
    void readBytesThrowsOnLengthBelowMinusOne() {
        ByteBuffer buffer = ByteBuffer.allocate(4).putInt(-2).flip();

        assertThatThrownBy(() -> ProtocolBuffers.readBytes(buffer))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void sizeOfStringMatchesWhatWriteStringWrites() {
        for (String value : new String[]{"", "orders", "مرحبا بالعالم"}) {
            ByteBuffer buffer = ByteBuffer.allocate(64);

            ProtocolBuffers.writeString(buffer, value);

            assertThat(ProtocolBuffers.sizeOfString(value)).as(value).isEqualTo(buffer.position());
        }
    }

    @Test
    void sizeOfBytesMatchesWhatWriteBytesWrites() {
        for (byte[] value : new byte[][]{null, new byte[0], {1, 2, 3}}) {
            ByteBuffer buffer = ByteBuffer.allocate(64);

            ProtocolBuffers.writeBytes(buffer, value);

            assertThat(ProtocolBuffers.sizeOfBytes(value)).isEqualTo(buffer.position());
        }
    }

    @Test
    void readCountThrowsOnNegativeCount() {
        ByteBuffer buffer = ByteBuffer.allocate(4).putInt(-1).flip();

        assertThatThrownBy(() -> ProtocolBuffers.readCount(buffer))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void ensureFullyReadThrowsWhenBytesRemain() {
        ByteBuffer buffer = ByteBuffer.wrap(new byte[]{1, 2});

        assertThatThrownBy(() -> ProtocolBuffers.ensureFullyRead(buffer))
                .isInstanceOf(InvalidPayloadException.class)
                .hasMessageContaining("2");
    }
}
