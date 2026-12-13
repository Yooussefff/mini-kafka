package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.InvalidPayloadException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProduceApiTest {

    @Test
    void requestRoundTrip() {
        byte[] key = "customer-7".getBytes(StandardCharsets.UTF_8);
        byte[] value = "order #42 created".getBytes(StandardCharsets.UTF_8);
        ProduceRequest request = new ProduceRequest("orders", List.of(new ProduceRecord(1, key, value)));

        ProduceRequest decoded = ProduceRequest.fromBytes(request.toBytes());

        assertThat(decoded.topic()).isEqualTo("orders");
        assertThat(decoded.records()).hasSize(1);
        assertThat(decoded.records().get(0).partition()).isEqualTo(1);
        assertThat(decoded.records().get(0).key()).isEqualTo(key);
        assertThat(decoded.records().get(0).value()).isEqualTo(value);
    }

    @Test
    void requestWithNullKeyAndBrokerChoosesPartition() {
        byte[] value = "no key".getBytes(StandardCharsets.UTF_8);
        ProduceRequest request = new ProduceRequest("orders", List.of(new ProduceRecord(-1, null, value)));

        ProduceRequest decoded = ProduceRequest.fromBytes(request.toBytes());

        assertThat(decoded.records().get(0).partition()).isEqualTo(-1);
        assertThat(decoded.records().get(0).key()).isNull();
        assertThat(decoded.records().get(0).value()).isEqualTo(value);
    }

    @Test
    void requestWithEmptyRecordsRoundTrip() {
        ProduceRequest request = new ProduceRequest("orders", List.of());

        ProduceRequest decoded = ProduceRequest.fromBytes(request.toBytes());

        assertThat(decoded.topic()).isEqualTo("orders");
        assertThat(decoded.records()).isEmpty();
    }

    @Test
    void responseRoundTripKeepsOrder() {
        ProduceResponse response = new ProduceResponse(List.of(new ProduceResult(1, 41L), new ProduceResult(0, 7L)));

        ProduceResponse decoded = ProduceResponse.fromBytes(response.toBytes());

        assertThat(decoded).isEqualTo(response);
    }

    @Test
    void responseWithEmptyResultsRoundTrip() {
        ProduceResponse response = new ProduceResponse(List.of());

        ProduceResponse decoded = ProduceResponse.fromBytes(response.toBytes());

        assertThat(decoded.results()).isEmpty();
    }

    @Test
    void truncatedPayloadThrows() {
        byte[] key = "k".getBytes(StandardCharsets.UTF_8);
        byte[] value = "v".getBytes(StandardCharsets.UTF_8);
        byte[] request = new ProduceRequest("orders", List.of(new ProduceRecord(0, key, value))).toBytes();
        byte[] response = new ProduceResponse(List.of(new ProduceResult(0, 5L))).toBytes();

        for (int n = 0; n < request.length; n++) {
            byte[] truncated = Arrays.copyOf(request, n);
            assertThatThrownBy(() -> ProduceRequest.fromBytes(truncated))
                    .as("request prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
        for (int n = 0; n < response.length; n++) {
            byte[] truncated = Arrays.copyOf(response, n);
            assertThatThrownBy(() -> ProduceResponse.fromBytes(truncated))
                    .as("response prefix of %d bytes", n)
                    .isInstanceOf(InvalidPayloadException.class);
        }
    }

    @Test
    void extraTrailingBytesThrow() {
        byte[] value = "v".getBytes(StandardCharsets.UTF_8);
        byte[] request = new ProduceRequest("orders", List.of(new ProduceRecord(0, null, value))).toBytes();
        byte[] response = new ProduceResponse(List.of(new ProduceResult(0, 5L))).toBytes();

        assertThatThrownBy(() -> ProduceRequest.fromBytes(Arrays.copyOf(request, request.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
        assertThatThrownBy(() -> ProduceResponse.fromBytes(Arrays.copyOf(response, response.length + 1)))
                .isInstanceOf(InvalidPayloadException.class);
    }
}
