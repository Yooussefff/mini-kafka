package com.minikafka.broker.topic;

import com.minikafka.broker.exception.InvalidTopicConfigException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicManagerTest {

    @TempDir
    Path tempDir;

    private TopicManager manager;

    private TopicManager openManager(int defaultPartitions) throws IOException {
        return new TopicManager(tempDir, 1_048_576, 1, Long.MAX_VALUE, Long.MAX_VALUE, defaultPartitions);
    }

    private void closeManager() throws IOException {
        if (manager == null) {
            return;
        }
        for (String name : manager.listTopics()) {
            manager.getTopic(name).close();
        }
    }

    @AfterEach
    void tearDown() throws IOException {
        closeManager();
    }

    @Test
    void createsTopicWithRequestedPartitions() throws IOException {
        manager = openManager(1);
        manager.createTopic("orders", new TopicConfig(null, null, 3));

        assertThat(manager.getTopic("orders").getPartitionCount()).isEqualTo(3);
        assertThat(tempDir.resolve("orders").resolve("0")).isDirectory();
        assertThat(tempDir.resolve("orders").resolve("2")).isDirectory();
    }

    @Test
    void usesDefaultPartitionsWhenNotSpecified() throws IOException {
        manager = openManager(2);
        manager.createTopic("orders", null);

        assertThat(manager.getTopic("orders").getPartitionCount()).isEqualTo(2);
    }

    @Test
    void partitionsAndMessagesSurviveRestart() throws IOException {
        manager = openManager(1);
        manager.createTopic("orders", new TopicConfig(null, null, 3));
        AppendResult result = manager.getTopic("orders").append(null, "customer-7".getBytes(), "hello".getBytes());

        closeManager();
        manager = openManager(1);

        Topic topic = manager.getTopic("orders");
        assertThat(topic.getPartitionCount()).isEqualTo(3);
        assertThat(topic.getPartition(result.partition()).read(0, 1)).hasSize(1);
    }

    @Test
    void partitionCountDoesNotChangeWhenDefaultChanges() throws IOException {
        manager = openManager(1);
        manager.createTopic("orders", null);

        closeManager();
        manager = openManager(5);

        assertThat(manager.getTopic("orders").getPartitionCount()).isEqualTo(1);
    }

    @Test
    void rejectsZeroPartitions() throws IOException {
        manager = openManager(1);

        assertThatThrownBy(() -> manager.createTopic("orders", new TopicConfig(null, null, 0)))
                .isInstanceOf(InvalidTopicConfigException.class);
    }
}