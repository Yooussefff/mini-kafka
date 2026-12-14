package com.minikafka.broker.integration;

import com.minikafka.broker.network.TcpServer;
import com.minikafka.client.BrokerException;
import com.minikafka.client.admin.AdminClient;
import com.minikafka.client.admin.TopicInfo;
import com.minikafka.client.consumer.Consumer;
import com.minikafka.client.consumer.ConsumerConfig;
import com.minikafka.client.consumer.ConsumerRecord;
import com.minikafka.client.consumer.OffsetReset;
import com.minikafka.client.producer.Producer;
import com.minikafka.client.producer.RecordMetadata;
import com.minikafka.common.protocol.ErrorCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = "minikafka.broker.port=0")
class EndToEndIntegrationTest {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);

    @TempDir
    static Path dataDir;

    @DynamicPropertySource
    static void brokerProperties(DynamicPropertyRegistry registry) {
        registry.add("minikafka.broker.data-dir", () -> dataDir.toString());
    }

    @Autowired
    TcpServer tcpServer;

    @Test
    void adminClientCreatesAndListsTopic() throws IOException {
        try (AdminClient admin = new AdminClient("localhost", port())) {
            admin.createTopic("orders", 3, -1, -1);

            List<TopicInfo> topics = admin.listTopics();

            assertThat(topics).contains(new TopicInfo("orders", 3));
        }
    }

    @Test
    void producedMessagesAreConsumedOnceInKeyOrderAndSamePartitionPerKey() throws Exception {
        createTopic("keyed-events", 3);
        List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>();

        try (Producer producer = new Producer("localhost", port())) {
            for (int i = 0; i < 100; i++) {
                String key = "key-" + (i % 10);
                String value = key + ":" + (i / 10);
                futures.add(producer.send("keyed-events", bytes(key), bytes(value)));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
        }

        List<ConsumerRecord> records = consumeAtLeast("keyed-events", OffsetReset.EARLIEST, 100);

        assertThat(records).hasSize(100);
        Set<String> values = new HashSet<>();
        Map<String, Set<Integer>> partitionsByKey = new HashMap<>();
        Map<String, List<Integer>> sequencesByKey = new HashMap<>();
        for (ConsumerRecord record : records) {
            String key = text(record.key());
            String value = text(record.value());
            values.add(value);
            partitionsByKey.computeIfAbsent(key, k -> new HashSet<>()).add(record.partition());
            sequencesByKey.computeIfAbsent(key, k -> new ArrayList<>()).add(Integer.parseInt(value.split(":")[1]));
        }
        assertThat(values).hasSize(100);
        assertThat(partitionsByKey).hasSize(10);
        for (Map.Entry<String, Set<Integer>> entry : partitionsByKey.entrySet()) {
            assertThat(entry.getValue()).as("partitions of %s", entry.getKey()).hasSize(1);
        }
        for (Map.Entry<String, List<Integer>> entry : sequencesByKey.entrySet()) {
            assertThat(entry.getValue()).as("order of %s", entry.getKey()).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        }
    }

    @Test
    void latestConsumerReceivesOnlyMessagesSentAfterAssign() throws Exception {
        createTopic("latest-events", 2);

        try (Producer producer = new Producer("localhost", port());
             Consumer consumer = new Consumer(config(OffsetReset.LATEST))) {
            for (int i = 0; i < 3; i++) {
                producer.send("latest-events", null, bytes("old-" + i)).get(5, TimeUnit.SECONDS);
            }
            consumer.assign("latest-events");

            for (int i = 0; i < 5; i++) {
                producer.send("latest-events", null, bytes("new-" + i)).get(5, TimeUnit.SECONDS);
            }
            List<ConsumerRecord> records = pollUntil(consumer, 5);

            assertThat(records).extracting(record -> text(record.value()))
                    .containsExactlyInAnyOrder("new-0", "new-1", "new-2", "new-3", "new-4");
            assertThat(consumer.poll(POLL_TIMEOUT)).isEmpty();
        }
    }

    @Test
    void sendToUnknownTopicFailsWithBrokerException() throws IOException {
        try (Producer producer = new Producer("localhost", port())) {
            CompletableFuture<RecordMetadata> future = producer.send("no-such-topic", null, bytes("a"));

            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOfSatisfying(BrokerException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
        }
    }

    private List<ConsumerRecord> consumeAtLeast(String topic, OffsetReset reset, int count) throws IOException {
        try (Consumer consumer = new Consumer(config(reset))) {
            consumer.assign(topic);
            List<ConsumerRecord> records = pollUntil(consumer, count);
            records.addAll(consumer.poll(POLL_TIMEOUT));
            return records;
        }
    }

    private static List<ConsumerRecord> pollUntil(Consumer consumer, int count) {
        List<ConsumerRecord> records = new ArrayList<>();
        await().atMost(Duration.ofSeconds(10)).pollInSameThread().pollInterval(Duration.ZERO).until(() -> {
            records.addAll(consumer.poll(POLL_TIMEOUT));
            return records.size() >= count;
        });
        return records;
    }

    private void createTopic(String name, int partitions) throws IOException {
        try (AdminClient admin = new AdminClient("localhost", port())) {
            admin.createTopic(name, partitions, -1, -1);
        }
    }

    private ConsumerConfig config(OffsetReset reset) {
        return new ConsumerConfig("localhost", port(), reset, 100, 100, 30_000);
    }

    private int port() {
        return tcpServer.boundPort();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] value) {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }
}
