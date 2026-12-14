package com.minikafka.broker.integration;

import com.minikafka.broker.network.RequestDispatcher;
import com.minikafka.broker.network.TcpServer;
import com.minikafka.broker.topic.TopicManager;
import com.minikafka.client.admin.AdminClient;
import com.minikafka.client.consumer.Consumer;
import com.minikafka.client.consumer.ConsumerConfig;
import com.minikafka.client.consumer.ConsumerRecord;
import com.minikafka.client.consumer.OffsetReset;
import com.minikafka.client.producer.Producer;
import com.minikafka.client.producer.RecordMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class BrokerRestartIntegrationTest {

    @TempDir
    Path dataDir;

    @Test
    void messagesSurviveBrokerRestart() throws Exception {
        TopicManager topicManager = newTopicManager();
        TcpServer server = new TcpServer(0, new RequestDispatcher(topicManager));
        server.start();
        try (AdminClient admin = new AdminClient("localhost", server.boundPort());
             Producer producer = new Producer("localhost", server.boundPort())) {
            admin.createTopic("durable-events", 2, -1, -1);
            List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                futures.add(producer.send("durable-events", ("key-" + i).getBytes(StandardCharsets.UTF_8),
                        ("value-" + i).getBytes(StandardCharsets.UTF_8)));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
        }
        topicManager.flushAll();
        server.stop();

        TcpServer restarted = new TcpServer(0, new RequestDispatcher(newTopicManager()));
        restarted.start();
        try (Consumer consumer = new Consumer(new ConsumerConfig("localhost", restarted.boundPort(),
                OffsetReset.EARLIEST, 100, 100, 30_000))) {
            consumer.assign("durable-events");
            List<ConsumerRecord> records = new ArrayList<>();
            await().atMost(Duration.ofSeconds(10)).pollInSameThread().pollInterval(Duration.ZERO).until(() -> {
                records.addAll(consumer.poll(Duration.ofMillis(200)));
                return records.size() >= 20;
            });

            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                expected.add("value-" + i);
            }
            assertThat(records).extracting(record -> new String(record.value(), StandardCharsets.UTF_8))
                    .containsExactlyInAnyOrderElementsOf(expected);
        } finally {
            restarted.stop();
        }
    }

    private TopicManager newTopicManager() throws Exception {
        return new TopicManager(dataDir, 1_048_576, 100, 604_800_000L, 1_073_741_824L, 1);
    }
}
