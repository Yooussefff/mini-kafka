package com.minikafka.client.consumer;

import com.minikafka.client.BrokerException;
import com.minikafka.client.FakeServer;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.FetchRequest;
import com.minikafka.common.protocol.api.FetchResponse;
import com.minikafka.common.protocol.api.FetchedRecord;
import com.minikafka.common.protocol.api.ListOffsetsRequest;
import com.minikafka.common.protocol.api.ListOffsetsResponse;
import com.minikafka.common.protocol.api.MetadataRequest;
import com.minikafka.common.protocol.api.MetadataResponse;
import com.minikafka.common.protocol.api.TopicMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConsumerTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(1);

    private final Map<String, List<List<FetchedRecord>>> topics = new ConcurrentHashMap<>();
    private final AtomicBoolean dropNextFetch = new AtomicBoolean();
    private FakeServer server;
    private int port;

    @BeforeEach
    void setUp() throws IOException {
        server = new FakeServer();
        port = server.port();
        server.serve(this::handle);
    }

    @AfterEach
    void tearDown() throws IOException {
        server.close();
    }

    @Test
    void earliestReturnsAllExistingRecordsFromAllPartitions() throws IOException {
        createTopic("orders", 2);
        append("orders", 0, "a");
        append("orders", 0, "b");
        append("orders", 1, "c");

        try (Consumer consumer = new Consumer(config(OffsetReset.EARLIEST, 100))) {
            consumer.assign("orders");

            List<ConsumerRecord> records = consumer.poll(TIMEOUT);

            assertThat(values(records)).containsExactlyInAnyOrder("a", "b", "c");
            assertThat(consumer.position("orders", 0)).isEqualTo(2);
            assertThat(consumer.position("orders", 1)).isEqualTo(1);
        }
    }

    @Test
    void latestReturnsOnlyRecordsAddedAfterAssign() throws IOException {
        createTopic("orders", 1);
        append("orders", 0, "old");

        try (Consumer consumer = new Consumer("localhost", port)) {
            consumer.assign("orders");
            append("orders", 0, "new");

            List<ConsumerRecord> records = consumer.poll(TIMEOUT);

            assertThat(values(records)).containsExactly("new");
            assertThat(records.get(0).topic()).isEqualTo("orders");
            assertThat(records.get(0).partition()).isEqualTo(0);
            assertThat(records.get(0).offset()).isEqualTo(1);
            assertThat(records.get(0).timestamp()).isEqualTo(1_000L);
            assertThat(records.get(0).key()).isEqualTo("key-1".getBytes());
            assertThat(consumer.position("orders", 0)).isEqualTo(2);
        }
    }

    @Test
    void secondPollReturnsOnlyNewRecordsAndThenEmptyAfterTimeout() throws IOException {
        createTopic("orders", 1);
        append("orders", 0, "a");

        try (Consumer consumer = new Consumer(config(OffsetReset.EARLIEST, 100))) {
            consumer.assign("orders");
            assertThat(values(consumer.poll(TIMEOUT))).containsExactly("a");
            append("orders", 0, "b");

            assertThat(values(consumer.poll(TIMEOUT))).containsExactly("b");

            long start = System.nanoTime();
            List<ConsumerRecord> empty = consumer.poll(Duration.ofMillis(300));
            assertThat(empty).isEmpty();
            assertThat(Duration.ofNanos(System.nanoTime() - start).toMillis()).isGreaterThanOrEqualTo(300);
        }
    }

    @Test
    void seekThenPollStartsFromThatOffset() throws IOException {
        createTopic("orders", 1);
        append("orders", 0, "a");
        append("orders", 0, "b");
        append("orders", 0, "c");

        try (Consumer consumer = new Consumer(config(OffsetReset.EARLIEST, 100))) {
            consumer.assign("orders");
            consumer.seek("orders", 0, 2);

            List<ConsumerRecord> records = consumer.poll(TIMEOUT);

            assertThat(values(records)).containsExactly("c");
            assertThat(records.get(0).offset()).isEqualTo(2);
        }
    }

    @Test
    void maxPollRecordsLimitsRecordsPerPartition() throws IOException {
        createTopic("orders", 1);
        for (int i = 0; i < 5; i++) {
            append("orders", 0, "v" + i);
        }

        try (Consumer consumer = new Consumer(config(OffsetReset.EARLIEST, 2))) {
            consumer.assign("orders");

            List<ConsumerRecord> records = consumer.poll(TIMEOUT);

            assertThat(values(records)).containsExactly("v0", "v1");
            assertThat(consumer.position("orders", 0)).isEqualTo(2);
        }
    }

    @Test
    void assignToUnknownTopicThrowsBrokerException() throws IOException {
        try (Consumer consumer = new Consumer("localhost", port)) {
            assertThatThrownBy(() -> consumer.assign("missing"))
                    .isInstanceOfSatisfying(BrokerException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
        }
    }

    @Test
    void offsetOutOfRangeResetsPositionWithPolicy() throws IOException {
        createTopic("orders", 1);
        append("orders", 0, "a");
        append("orders", 0, "b");

        try (Consumer consumer = new Consumer(config(OffsetReset.EARLIEST, 100))) {
            consumer.assign("orders");
            consumer.seek("orders", 0, 50);

            List<ConsumerRecord> records = consumer.poll(TIMEOUT);

            assertThat(values(records)).containsExactly("a", "b");
            assertThat(consumer.position("orders", 0)).isEqualTo(2);
        }
    }

    @Test
    void pollRetriesWhenFetchConnectionDrops() throws IOException {
        createTopic("orders", 1);
        append("orders", 0, "a");
        append("orders", 0, "b");

        try (Consumer consumer = new Consumer(config(OffsetReset.EARLIEST, 100))) {
            consumer.assign("orders");
            dropNextFetch.set(true);

            List<ConsumerRecord> records = consumer.poll(TIMEOUT);

            assertThat(values(records)).containsExactly("a", "b");
            assertThat(records.get(0).offset()).isEqualTo(0);
            assertThat(consumer.position("orders", 0)).isEqualTo(2);
            assertThat(dropNextFetch.get()).isFalse();
        }
    }

    private ConsumerConfig config(OffsetReset reset, int maxPollRecords) {
        return new ConsumerConfig("localhost", port, reset, maxPollRecords, 100, 30_000);
    }

    private ResponseFrame handle(RequestFrame request) {
        if (request.apiKey() == ApiKey.FETCH && dropNextFetch.getAndSet(false)) {
            throw new IllegalStateException("drop the connection");
        }
        return switch (request.apiKey()) {
            case METADATA -> metadata(request);
            case LIST_OFFSETS -> listOffsets(request);
            case FETCH -> fetch(request);
            default -> error(request, ErrorCode.INVALID_REQUEST);
        };
    }

    private ResponseFrame metadata(RequestFrame request) {
        List<TopicMetadata> result = new ArrayList<>();
        for (String name : MetadataRequest.fromBytes(request.payload()).topics()) {
            List<List<FetchedRecord>> partitions = topics.get(name);
            if (partitions == null) {
                result.add(new TopicMetadata(name, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0));
            } else {
                result.add(new TopicMetadata(name, ErrorCode.NONE, partitions.size()));
            }
        }
        return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new MetadataResponse(result).toBytes());
    }

    private ResponseFrame listOffsets(RequestFrame request) {
        ListOffsetsRequest listOffsets = ListOffsetsRequest.fromBytes(request.payload());
        List<FetchedRecord> log = topics.get(listOffsets.topic()).get(listOffsets.partition());
        return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new ListOffsetsResponse(0, log.size()).toBytes());
    }

    private ResponseFrame fetch(RequestFrame request) {
        FetchRequest fetch = FetchRequest.fromBytes(request.payload());
        List<FetchedRecord> log = topics.get(fetch.topic()).get(fetch.partition());
        if (fetch.offset() < 0 || fetch.offset() > log.size()) {
            return error(request, ErrorCode.OFFSET_OUT_OF_RANGE);
        }
        int from = (int) fetch.offset();
        int to = Math.min(log.size(), from + fetch.maxMessages());
        return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new FetchResponse(log.subList(from, to)).toBytes());
    }

    private static ResponseFrame error(RequestFrame request, ErrorCode errorCode) {
        return new ResponseFrame(request.correlationId(), errorCode, null);
    }

    private void createTopic(String name, int partitions) {
        List<List<FetchedRecord>> logs = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            logs.add(new CopyOnWriteArrayList<>());
        }
        topics.put(name, logs);
    }

    private void append(String topic, int partition, String value) {
        List<FetchedRecord> log = topics.get(topic).get(partition);
        long offset = log.size();
        log.add(new FetchedRecord(offset, offset * 1_000L, ("key-" + offset).getBytes(), value.getBytes()));
    }

    private static List<String> values(List<ConsumerRecord> records) {
        return records.stream().map(record -> new String(record.value())).toList();
    }
}
