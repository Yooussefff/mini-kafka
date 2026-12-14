package com.minikafka.client.producer;

import com.minikafka.client.BrokerException;
import com.minikafka.client.FakeServer;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.ProduceRecord;
import com.minikafka.common.protocol.api.ProduceRequest;
import com.minikafka.common.protocol.api.ProduceResponse;
import com.minikafka.common.protocol.api.ProduceResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProducerTest {

    private FakeServer server;
    private int port;

    @BeforeEach
    void setUp() throws IOException {
        server = new FakeServer();
        port = server.port();
    }

    @AfterEach
    void tearDown() throws IOException {
        server.close();
    }

    @Test
    void sendCompletesWithPartitionAndOffsetFromBroker() throws Exception {
        startServer(request -> success(request, new ProduceResult(2, 41L)));

        try (Producer producer = new Producer("localhost", port)) {
            RecordMetadata metadata = producer.send("orders", "k".getBytes(), "v".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(metadata).isEqualTo(new RecordMetadata("orders", 2, 41L));
        }
    }

    @Test
    void twoSendsGetIncreasingOffsets() throws Exception {
        AtomicLong nextOffset = new AtomicLong();
        startServer(request -> success(request, new ProduceResult(0, nextOffset.getAndIncrement())));

        try (Producer producer = new Producer("localhost", port)) {
            RecordMetadata first = producer.send("orders", null, "a".getBytes()).get(5, TimeUnit.SECONDS);
            RecordMetadata second = producer.send("orders", null, "b".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(first.offset()).isEqualTo(0L);
            assertThat(second.offset()).isEqualTo(1L);
        }
    }

    @Test
    void errorFromBrokerFailsTheFutureWithBrokerException() throws Exception {
        startServer(request -> new ResponseFrame(request.correlationId(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null));

        try (Producer producer = new Producer("localhost", port)) {
            CompletableFuture<RecordMetadata> future = producer.send("missing", null, "a".getBytes());

            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOfSatisfying(BrokerException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
        }
    }

    @Test
    void nullKeyAndExplicitPartitionAreSentCorrectly() throws Exception {
        AtomicReference<RequestFrame> received = new AtomicReference<>();
        startServer(request -> {
            received.set(request);
            return success(request, new ProduceResult(3, 0L));
        });

        try (Producer producer = new Producer("localhost", port)) {
            producer.send("orders", 3, null, "v".getBytes()).get(5, TimeUnit.SECONDS);
        }

        assertThat(received.get().apiKey()).isEqualTo(ApiKey.PRODUCE);
        ProduceRequest request = ProduceRequest.fromBytes(received.get().payload());
        assertThat(request.topic()).isEqualTo("orders");
        assertThat(request.records()).hasSize(1);
        ProduceRecord record = request.records().get(0);
        assertThat(record.partition()).isEqualTo(3);
        assertThat(record.key()).isNull();
        assertThat(record.value()).isEqualTo("v".getBytes());
    }

    @Test
    void quickSendsArriveAsOneRequestWithOffsetsInSendOrder() throws Exception {
        List<ProduceRequest> received = new CopyOnWriteArrayList<>();
        startServer(recordingHandler(received));

        try (Producer producer = new Producer(config(100, 50))) {
            List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                futures.add(producer.send("orders", null, ("v" + i).getBytes()));
            }

            for (int i = 0; i < 10; i++) {
                assertThat(futures.get(i).get(5, TimeUnit.SECONDS).offset()).isEqualTo(i);
            }
            assertThat(received).hasSize(1);
            assertThat(received.get(0).records()).hasSize(10);
            for (int i = 0; i < 10; i++) {
                assertThat(received.get(0).records().get(i).value()).isEqualTo(("v" + i).getBytes());
            }
        }
    }

    @Test
    void fullBatchesAreSentRightAwayAndTheRestAfterLinger() throws Exception {
        List<ProduceRequest> received = new CopyOnWriteArrayList<>();
        startServer(recordingHandler(received));

        try (Producer producer = new Producer(config(3, 50))) {
            List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                futures.add(producer.send("orders", null, ("v" + i).getBytes()));
            }

            for (CompletableFuture<RecordMetadata> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
            assertThat(received).extracting(request -> request.records().size()).containsExactly(3, 3, 1);
        }
    }

    @Test
    void singleSendCompletesAfterLinger() throws Exception {
        List<ProduceRequest> received = new CopyOnWriteArrayList<>();
        startServer(recordingHandler(received));

        try (Producer producer = new Producer(config(100, 50))) {
            long start = System.nanoTime();

            RecordMetadata metadata = producer.send("orders", null, "a".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isGreaterThanOrEqualTo(50);
            assertThat(metadata.offset()).isEqualTo(0L);
            assertThat(received).hasSize(1);
        }
    }

    @Test
    void differentTopicsGoInDifferentRequests() throws Exception {
        List<ProduceRequest> received = new CopyOnWriteArrayList<>();
        startServer(recordingHandler(received));

        try (Producer producer = new Producer(config(100, 50))) {
            CompletableFuture<RecordMetadata> a = producer.send("orders", null, "a".getBytes());
            CompletableFuture<RecordMetadata> b = producer.send("payments", null, "b".getBytes());
            CompletableFuture<RecordMetadata> c = producer.send("orders", null, "c".getBytes());

            assertThat(a.get(5, TimeUnit.SECONDS).topic()).isEqualTo("orders");
            assertThat(b.get(5, TimeUnit.SECONDS).topic()).isEqualTo("payments");
            assertThat(c.get(5, TimeUnit.SECONDS).topic()).isEqualTo("orders");
            assertThat(received).hasSize(2);
            assertThat(received).extracting(ProduceRequest::topic).containsExactlyInAnyOrder("orders", "payments");
            for (ProduceRequest request : received) {
                assertThat(request.records()).hasSize(request.topic().equals("orders") ? 2 : 1);
            }
        }
    }

    @Test
    void errorResponseFailsAllFuturesOfTheBatch() throws Exception {
        startServer(request -> new ResponseFrame(request.correlationId(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null));

        try (Producer producer = new Producer(config(100, 50))) {
            List<CompletableFuture<RecordMetadata>> futures = List.of(
                    producer.send("missing", null, "a".getBytes()),
                    producer.send("missing", null, "b".getBytes()),
                    producer.send("missing", null, "c".getBytes()));

            for (CompletableFuture<RecordMetadata> future : futures) {
                assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .cause()
                        .isInstanceOfSatisfying(BrokerException.class,
                                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
            }
        }
    }

    @Test
    void flushSendsWithoutWaitingForLinger() throws Exception {
        List<ProduceRequest> received = new CopyOnWriteArrayList<>();
        startServer(recordingHandler(received));

        try (Producer producer = new Producer(config(100, 60_000))) {
            CompletableFuture<RecordMetadata> a = producer.send("orders", null, "a".getBytes());
            CompletableFuture<RecordMetadata> b = producer.send("orders", null, "b".getBytes());

            producer.flush();

            assertThat(a.get(5, TimeUnit.SECONDS).offset()).isEqualTo(0L);
            assertThat(b.get(5, TimeUnit.SECONDS).offset()).isEqualTo(1L);
            assertThat(received).hasSize(1);
        }
    }

    @Test
    void closeSendsPendingRecords() throws Exception {
        List<ProduceRequest> received = new CopyOnWriteArrayList<>();
        startServer(recordingHandler(received));
        Producer producer = new Producer(config(100, 60_000));
        CompletableFuture<RecordMetadata> a = producer.send("orders", null, "a".getBytes());
        CompletableFuture<RecordMetadata> b = producer.send("orders", null, "b".getBytes());

        producer.close();

        assertThat(a).isCompletedWithValue(new RecordMetadata("orders", 0, 0L));
        assertThat(b).isCompletedWithValue(new RecordMetadata("orders", 0, 1L));
        assertThat(received).hasSize(1);
        assertThat(received.get(0).records()).hasSize(2);
    }

    @Test
    void retrySucceedsWhenFirstRequestIsIgnored() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        startServer(request -> requests.incrementAndGet() == 1 ? null : success(request, new ProduceResult(0, 7L)));

        try (Producer producer = new Producer(new ProducerConfig("localhost", port, 100, 0, 3, 50, 200))) {
            RecordMetadata metadata = producer.send("orders", null, "a".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(metadata.offset()).isEqualTo(7L);
            assertThat(requests.get()).isEqualTo(2);
        }
    }

    @Test
    void sendFailsAfterRetriesAreUsedUp() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        startServer(request -> {
            requests.incrementAndGet();
            return null;
        });

        try (Producer producer = new Producer(new ProducerConfig("localhost", port, 100, 0, 2, 50, 100))) {
            CompletableFuture<RecordMetadata> future = producer.send("orders", null, "a".getBytes());

            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(TimeoutException.class);
            assertThat(requests.get()).isEqualTo(3);
        }
    }

    @Test
    void brokerErrorIsNotRetried() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        startServer(request -> {
            requests.incrementAndGet();
            return new ResponseFrame(request.correlationId(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null);
        });

        try (Producer producer = new Producer(new ProducerConfig("localhost", port, 100, 0, 3, 50, 200))) {
            CompletableFuture<RecordMetadata> future = producer.send("missing", null, "a".getBytes());

            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(BrokerException.class);
            assertThat(requests.get()).isEqualTo(1);
        }
    }

    private ProducerConfig config(int batchSize, long lingerMs) {
        return new ProducerConfig("localhost", port, batchSize, lingerMs, 3, 100, 30_000);
    }

    private static Function<RequestFrame, ResponseFrame> recordingHandler(List<ProduceRequest> received) {
        AtomicLong nextOffset = new AtomicLong();
        return request -> {
            ProduceRequest produce = ProduceRequest.fromBytes(request.payload());
            received.add(produce);
            List<ProduceResult> results = new ArrayList<>();
            for (int i = 0; i < produce.records().size(); i++) {
                results.add(new ProduceResult(0, nextOffset.getAndIncrement()));
            }
            return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new ProduceResponse(results).toBytes());
        };
    }

    private static ResponseFrame success(RequestFrame request, ProduceResult result) {
        return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new ProduceResponse(List.of(result)).toBytes());
    }

    private void startServer(Function<RequestFrame, ResponseFrame> handler) {
        server.serve(handler);
    }
}
