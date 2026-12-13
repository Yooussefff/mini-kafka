package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FetchApiTest {

    @Test
    void requestRoundTrip() {
        FetchRequest request = new FetchRequest("orders", 1, 57L, 100);

        FetchRequest decoded = FetchRequest.fromBytes(request.toBytes());

        assertThat(decoded).isEqualTo(request);
    }

    @Test
    void responseRoundTrip() {
        byte[] key = "customer-7".getBytes(StandardCharsets.UTF_8);
        byte[] value = "order #42 created".getBytes(StandardCharsets.UTF_8);
        FetchResponse response = new FetchResponse(List.of(new FetchedRecord(57L, 1_765_600_000_000L, key, value)));

        FetchResponse decoded = FetchResponse.fromBytes(response.toBytes());

        assertThat(decoded.records()).hasSize(1);
        assertThat(decoded.records().get(0).offset()).isEqualTo(57L);
        assertThat(decoded.records().get(0).timestamp()).isEqualTo(1_765_600_000_000L);
        assertThat(decoded.records().get(0).key()).isEqualTo(key);
        assertThat(decoded.records().get(0).value()).isEqualTo(value);
    }

    @Test
    void responseWithNullKey() {
        byte[] value = "no key".getBytes(StandardCharsets.UTF_8);
        FetchResponse response = new FetchResponse(List.of(new FetchedRecord(58L, 1L, null, value)));

        FetchResponse decoded = FetchResponse.fromBytes(response.toBytes());

        assertThat(decoded.records().get(0).key()).isNull();
        assertThat(decoded.records().get(0).value()).isEqualTo(value);
    }

    @Test
    void responseWithEmptyRecordsMeansConsumerIsCaughtUp() {
        FetchResponse response = new FetchResponse(List.of());

        byte[] payload = response.toBytes();
        FetchResponse decoded = FetchResponse.fromBytes(payload);

        assertThat(payload).hasSize(4);
        assertThat(decoded.records()).isEmpty();
    }

    @Test
    void truncatedPayloadThrows() {
        byte[] key = "k".getBytes(StandardCharsets.UTF_8);
        byte[] value = "v".getBytes(StandardCharsets.UTF_8);
        byte[] request = new FetchRequest("orders", 1, 57L, 100).toBytes();
        byte[] response = new FetchResponse(List.of(new FetchedRecord(1L, 2L, key, value))).toBytes();

        for (int n = 0; n < request.length; n++) {
            byte[] truncated = Arrays.copyOf(request, n);
            assertThatThrownBy(() -> FetchRequest.fromBytes(truncated))
                    .as("request prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
        for (int n = 0; n < response.length; n++) {
            byte[] truncated = Arrays.copyOf(response, n);
            assertThatThrownBy(() -> FetchResponse.fromBytes(truncated))
                    .as("response prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
    }

    @Test
    void extraTrailingBytesThrow() {
        byte[] value = "v".getBytes(StandardCharsets.UTF_8);
        byte[] request = new FetchRequest("orders", 1, 57L, 100).toBytes();
        byte[] response = new FetchResponse(List.of(new FetchedRecord(1L, 2L, null, value))).toBytes();

        assertThatThrownBy(() -> FetchRequest.fromBytes(Arrays.copyOf(request, request.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
        assertThatThrownBy(() -> FetchResponse.fromBytes(Arrays.copyOf(response, response.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
    }
}
