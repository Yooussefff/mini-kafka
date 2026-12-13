package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ListOffsetsApiTest {

    @Test
    void requestRoundTrip() {
        ListOffsetsRequest request = new ListOffsetsRequest("orders", 2);

        ListOffsetsRequest decoded = ListOffsetsRequest.fromBytes(request.toBytes());

        assertThat(decoded).isEqualTo(request);
    }

    @Test
    void responseRoundTrip() {
        ListOffsetsResponse response = new ListOffsetsResponse(1_000L, 5_000_000_000L);

        byte[] payload = response.toBytes();
        ListOffsetsResponse decoded = ListOffsetsResponse.fromBytes(payload);

        assertThat(payload).hasSize(16);
        assertThat(decoded).isEqualTo(response);
    }

    @Test
    void truncatedPayloadThrows() {
        byte[] request = new ListOffsetsRequest("orders", 2).toBytes();
        byte[] response = new ListOffsetsResponse(1L, 2L).toBytes();

        for (int n = 0; n < request.length; n++) {
            byte[] truncated = Arrays.copyOf(request, n);
            assertThatThrownBy(() -> ListOffsetsRequest.fromBytes(truncated))
                    .as("request prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
        for (int n = 0; n < response.length; n++) {
            byte[] truncated = Arrays.copyOf(response, n);
            assertThatThrownBy(() -> ListOffsetsResponse.fromBytes(truncated))
                    .as("response prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
    }

    @Test
    void extraTrailingBytesThrow() {
        byte[] request = new ListOffsetsRequest("orders", 2).toBytes();
        byte[] response = new ListOffsetsResponse(1L, 2L).toBytes();

        assertThatThrownBy(() -> ListOffsetsRequest.fromBytes(Arrays.copyOf(request, request.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
        assertThatThrownBy(() -> ListOffsetsResponse.fromBytes(Arrays.copyOf(response, response.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
    }
}
