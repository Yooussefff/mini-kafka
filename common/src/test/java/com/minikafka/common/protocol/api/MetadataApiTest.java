package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.InvalidPayloadException;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetadataApiTest {

    @Test
    void requestRoundTrip() {
        MetadataRequest request = new MetadataRequest(List.of("orders", "payments"));

        MetadataRequest decoded = MetadataRequest.fromBytes(request.toBytes());

        assertThat(decoded).isEqualTo(request);
    }

    @Test
    void requestWithEmptyTopicsRoundTrip() {
        MetadataRequest request = new MetadataRequest(List.of());

        MetadataRequest decoded = MetadataRequest.fromBytes(request.toBytes());

        assertThat(decoded.topics()).isEmpty();
    }

    @Test
    void responseRoundTrip() {
        MetadataResponse response = new MetadataResponse(List.of(
                new TopicMetadata("orders", ErrorCode.NONE, 3),
                new TopicMetadata("missing", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0)));

        MetadataResponse decoded = MetadataResponse.fromBytes(response.toBytes());

        assertThat(decoded).isEqualTo(response);
    }

    @Test
    void responseWithEmptyTopicsRoundTrip() {
        MetadataResponse response = new MetadataResponse(List.of());

        MetadataResponse decoded = MetadataResponse.fromBytes(response.toBytes());

        assertThat(decoded.topics()).isEmpty();
    }

    @Test
    void truncatedPayloadThrows() {
        byte[] request = new MetadataRequest(List.of("orders")).toBytes();
        byte[] response = new MetadataResponse(List.of(new TopicMetadata("orders", ErrorCode.NONE, 3))).toBytes();

        for (int n = 0; n < request.length; n++) {
            byte[] truncated = Arrays.copyOf(request, n);
            assertThatThrownBy(() -> MetadataRequest.fromBytes(truncated))
                    .as("request prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
        for (int n = 0; n < response.length; n++) {
            byte[] truncated = Arrays.copyOf(response, n);
            assertThatThrownBy(() -> MetadataResponse.fromBytes(truncated))
                    .as("response prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
    }

    @Test
    void extraTrailingBytesThrow() {
        byte[] request = new MetadataRequest(List.of("orders")).toBytes();
        byte[] response = new MetadataResponse(List.of(new TopicMetadata("orders", ErrorCode.NONE, 3))).toBytes();

        assertThatThrownBy(() -> MetadataRequest.fromBytes(Arrays.copyOf(request, request.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
        assertThatThrownBy(() -> MetadataResponse.fromBytes(Arrays.copyOf(response, response.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void negativeTopicCountThrows() {
        byte[] payload = ByteBuffer.allocate(4).putInt(-1).array();

        assertThatThrownBy(() -> MetadataRequest.fromBytes(payload))
                .isInstanceOf(InvalidPayloadException.class);
        assertThatThrownBy(() -> MetadataResponse.fromBytes(payload))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void unknownErrorCodeThrows() {
        ByteBuffer buffer = ByteBuffer.allocate(4 + 2 + 1 + 2 + 4);
        buffer.putInt(1).putShort((short) 1).put((byte) 'a').putShort((short) 999).putInt(3);

        assertThatThrownBy(() -> MetadataResponse.fromBytes(buffer.array()))
                .isInstanceOf(InvalidPayloadException.class);
    }
}
