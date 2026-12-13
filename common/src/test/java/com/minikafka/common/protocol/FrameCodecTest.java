package com.minikafka.common.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FrameCodecTest {

    @Test
    void encodeRequestWritesFieldsInOrder() {
        byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);
        RequestFrame frame = new RequestFrame(ApiKey.PRODUCE, (short) 0, 42, payload);

        ByteBuffer buffer = FrameCodec.encodeRequest(frame);

        assertThat(buffer.getInt()).isEqualTo(FrameCodec.REQUEST_HEADER_SIZE + payload.length);
        assertThat(buffer.getShort()).isEqualTo(ApiKey.PRODUCE.getCode());
        assertThat(buffer.getShort()).isEqualTo((short) 0);
        assertThat(buffer.getInt()).isEqualTo(42);

        byte[] actualPayload = new byte[payload.length];
        buffer.get(actualPayload);
        assertThat(actualPayload).isEqualTo(payload);

        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void encodeRequestWithEmptyPayload() {
        RequestFrame frame = new RequestFrame(ApiKey.METADATA, (short) 0, 7, null);

        ByteBuffer buffer = FrameCodec.encodeRequest(frame);

        assertThat(buffer.getInt()).isEqualTo(FrameCodec.REQUEST_HEADER_SIZE);
        assertThat(buffer.getShort()).isEqualTo(ApiKey.METADATA.getCode());
        assertThat(buffer.getShort()).isEqualTo((short) 0);
        assertThat(buffer.getInt()).isEqualTo(7);
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void decodeRequestRoundTrip() {
        byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);
        RequestFrame original = new RequestFrame(ApiKey.PRODUCE, (short) 1, 42, payload);

        ByteBuffer buffer = FrameCodec.encodeRequest(original);
        RequestFrame decoded = FrameCodec.decodeRequest(buffer).orElseThrow();

        assertThat(decoded.apiKey()).isEqualTo(original.apiKey());
        assertThat(decoded.apiVersion()).isEqualTo(original.apiVersion());
        assertThat(decoded.correlationId()).isEqualTo(original.correlationId());
        assertThat(decoded.payload()).isEqualTo(original.payload());
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void decodeRequestWithEmptyPayload() {
        RequestFrame original = new RequestFrame(ApiKey.METADATA, (short) 0, 7, null);

        RequestFrame decoded = FrameCodec.decodeRequest(FrameCodec.encodeRequest(original)).orElseThrow();

        assertThat(decoded.apiKey()).isEqualTo(ApiKey.METADATA);
        assertThat(decoded.correlationId()).isEqualTo(7);
        assertThat(decoded.payload()).isEmpty();
    }

    @Test
    void decodeRequestReadsOnlyOneFrameWhenTwoAreInTheBuffer() {
        RequestFrame first = new RequestFrame(ApiKey.PRODUCE, (short) 0, 1, "aaa".getBytes(StandardCharsets.UTF_8));
        RequestFrame second = new RequestFrame(ApiKey.FETCH, (short) 0, 2, "bbbbbb".getBytes(StandardCharsets.UTF_8));

        ByteBuffer firstBytes = FrameCodec.encodeRequest(first);
        ByteBuffer secondBytes = FrameCodec.encodeRequest(second);
        ByteBuffer both = ByteBuffer.allocate(firstBytes.remaining() + secondBytes.remaining());
        both.put(firstBytes).put(secondBytes).flip();

        RequestFrame decodedFirst = FrameCodec.decodeRequest(both).orElseThrow();
        assertThat(decodedFirst.correlationId()).isEqualTo(1);
        assertThat(decodedFirst.payload()).isEqualTo(first.payload());

        RequestFrame decodedSecond = FrameCodec.decodeRequest(both).orElseThrow();
        assertThat(decodedSecond.correlationId()).isEqualTo(2);
        assertThat(decodedSecond.apiKey()).isEqualTo(ApiKey.FETCH);
        assertThat(decodedSecond.payload()).isEqualTo(second.payload());

        assertThat(both.remaining()).isZero();
    }

    @Test
    void decodeRequestReturnsEmptyWhenSizeFieldIsIncomplete() {
        ByteBuffer buffer = ByteBuffer.wrap(new byte[]{0, 0, 0});

        assertThat(FrameCodec.decodeRequest(buffer)).isEmpty();
        assertThat(buffer.position()).isZero();
    }

    @Test
    void decodeRequestReturnsEmptyWhenPayloadIsIncomplete() {
        RequestFrame frame = new RequestFrame(ApiKey.PRODUCE, (short) 0, 1, "hello".getBytes(StandardCharsets.UTF_8));
        byte[] full = FrameCodec.encodeRequest(frame).array();
        ByteBuffer buffer = ByteBuffer.wrap(Arrays.copyOf(full, full.length - 2));

        assertThat(FrameCodec.decodeRequest(buffer)).isEmpty();
        assertThat(buffer.position()).isZero();
    }

    @Test
    void decodeRequestReturnsEmptyForEveryPrefixAndFrameOnlyWhenComplete() {
        RequestFrame frame = new RequestFrame(ApiKey.FETCH, (short) 0, 9, "abc".getBytes(StandardCharsets.UTF_8));
        byte[] full = FrameCodec.encodeRequest(frame).array();

        for (int n = 0; n < full.length; n++) {
            ByteBuffer partial = ByteBuffer.wrap(Arrays.copyOf(full, n));
            assertThat(FrameCodec.decodeRequest(partial))
                    .as("prefix of %d bytes", n)
                    .isEmpty();
            assertThat(partial.position()).isZero();
        }

        RequestFrame decoded = FrameCodec.decodeRequest(ByteBuffer.wrap(full)).orElseThrow();
        assertThat(decoded.correlationId()).isEqualTo(9);
        assertThat(decoded.payload()).isEqualTo(frame.payload());
    }

    @Test
    void decodeRequestRejectsHugeSizeImmediately() {
        ByteBuffer buffer = ByteBuffer.allocate(4).putInt(2_000_000_000).flip();

        assertThatThrownBy(() -> FrameCodec.decodeRequest(buffer))
                .isInstanceOf(InvalidFrameException.class)
                .hasMessageContaining("2000000000");
    }

    @Test
    void decodeRequestRejectsNegativeSize() {
        ByteBuffer buffer = ByteBuffer.allocate(4).putInt(-5).flip();

        assertThatThrownBy(() -> FrameCodec.decodeRequest(buffer))
                .isInstanceOf(InvalidFrameException.class);
    }

    @Test
    void decodeRequestRejectsSizeSmallerThanHeader() {
        ByteBuffer buffer = ByteBuffer.allocate(4 + 3).putInt(3).put(new byte[3]).flip();

        assertThatThrownBy(() -> FrameCodec.decodeRequest(buffer))
                .isInstanceOf(InvalidFrameException.class);
    }

    @Test
    void decodeRequestAcceptsSizeExactlyAtMax() {
        int size = FrameCodec.MAX_FRAME_SIZE;
        ByteBuffer buffer = ByteBuffer.allocate(4 + size);
        buffer.putInt(size)
                .putShort(ApiKey.PRODUCE.getCode())
                .putShort((short) 0)
                .putInt(1)
                .put(new byte[size - FrameCodec.REQUEST_HEADER_SIZE])
                .flip();

        assertThat(FrameCodec.decodeRequest(buffer)).isPresent();
    }

    @Test
    void responseRoundTrip() {
        byte[] payload = "ok".getBytes(StandardCharsets.UTF_8);
        ResponseFrame original = new ResponseFrame(42, ErrorCode.NONE, payload);

        ByteBuffer buffer = FrameCodec.encodeResponse(original);
        ResponseFrame decoded = FrameCodec.decodeResponse(buffer).orElseThrow();

        assertThat(decoded.correlationId()).isEqualTo(42);
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.NONE);
        assertThat(decoded.payload()).isEqualTo(payload);
        assertThat(buffer.remaining()).isZero();
    }

    @Test
    void responseWithErrorAndNoPayload() {
        ResponseFrame original = new ResponseFrame(7, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null);

        ByteBuffer buffer = FrameCodec.encodeResponse(original);
        assertThat(buffer.remaining()).isEqualTo(FrameCodec.SIZE_FIELD_LENGTH + FrameCodec.RESPONSE_HEADER_SIZE);

        ResponseFrame decoded = FrameCodec.decodeResponse(buffer).orElseThrow();
        assertThat(decoded.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        assertThat(decoded.payload()).isEmpty();
    }

    @Test
    void decodeResponseReturnsEmptyForEveryPrefix() {
        ResponseFrame frame = new ResponseFrame(9, ErrorCode.NONE, "abc".getBytes(StandardCharsets.UTF_8));
        byte[] full = FrameCodec.encodeResponse(frame).array();

        for (int n = 0; n < full.length; n++) {
            ByteBuffer partial = ByteBuffer.wrap(Arrays.copyOf(full, n));
            assertThat(FrameCodec.decodeResponse(partial)).as("prefix of %d bytes", n).isEmpty();
            assertThat(partial.position()).isZero();
        }
    }

    @Test
    void decodeResponseRejectsHugeSize() {
        ByteBuffer buffer = ByteBuffer.allocate(4).putInt(2_000_000_000).flip();

        assertThatThrownBy(() -> FrameCodec.decodeResponse(buffer))
                .isInstanceOf(InvalidFrameException.class);
    }
}