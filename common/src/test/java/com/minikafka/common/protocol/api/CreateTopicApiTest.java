package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreateTopicApiTest {

    @Test
    void requestRoundTrip() {
        CreateTopicRequest request = new CreateTopicRequest("orders", 3, 60_000L, 1_048_576L);

        CreateTopicRequest decoded = CreateTopicRequest.fromBytes(request.toBytes());

        assertThat(decoded).isEqualTo(request);
    }

    @Test
    void requestWithBrokerDefaultsRoundTrip() {
        CreateTopicRequest request = new CreateTopicRequest("orders", -1, -1L, -1L);

        CreateTopicRequest decoded = CreateTopicRequest.fromBytes(request.toBytes());

        assertThat(decoded).isEqualTo(request);
    }

    @Test
    void responseRoundTripWithEmptyPayload() {
        byte[] payload = new CreateTopicResponse().toBytes();

        assertThat(payload).isEmpty();
        assertThat(CreateTopicResponse.fromBytes(payload)).isEqualTo(new CreateTopicResponse());
    }

    @Test
    void truncatedRequestThrows() {
        byte[] full = new CreateTopicRequest("orders", 3, 1L, 2L).toBytes();

        for (int n = 0; n < full.length; n++) {
            byte[] truncated = Arrays.copyOf(full, n);
            assertThatThrownBy(() -> CreateTopicRequest.fromBytes(truncated))
                    .as("prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
    }

    @Test
    void extraTrailingBytesThrow() {
        byte[] request = new CreateTopicRequest("orders", 3, 1L, 2L).toBytes();

        assertThatThrownBy(() -> CreateTopicRequest.fromBytes(Arrays.copyOf(request, request.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
        assertThatThrownBy(() -> CreateTopicResponse.fromBytes(new byte[]{0}))
                .isInstanceOf(InvalidPayloadException.class);
    }
}
