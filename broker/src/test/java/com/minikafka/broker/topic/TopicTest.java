package com.minikafka.broker.topic;

import com.minikafka.broker.exception.PartitionNotFoundException;
import com.minikafka.broker.message.Message;
import com.minikafka.broker.storage.SegmentedLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicTest {

    @TempDir
    java.nio.file.Path tempDir;

    private Topic topic;

    @BeforeEach
    void setUp() throws IOException {
        List<SegmentedLog> partitions = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            partitions.add(new SegmentedLog(tempDir.resolve(String.valueOf(i)),
                    1_048_576, 1, Long.MAX_VALUE, Long.MAX_VALUE));
        }
        topic = new Topic("orders", partitions);
    }

    @AfterEach
    void tearDown() throws IOException {
        topic.close();
    }

    @Test
    void appendWithoutKeyDistributesRoundRobin() throws IOException {
        List<Integer> partitions = new ArrayList<>();
        List<Long> offsets = new ArrayList<>();

        for (int i = 0; i < 6; i++) {
            AppendResult result = topic.append(null, null, ("msg-" + i).getBytes());
            partitions.add(result.partition());
            offsets.add(result.offset());
        }

        assertThat(partitions).containsExactly(0, 1, 2, 0, 1, 2);
        assertThat(offsets).containsExactly(0L, 0L, 0L, 1L, 1L, 1L);
    }

    @Test
    void sameKeyGoesToSamePartitionInOrder() throws IOException {
        byte[] key = "customer-7".getBytes();
        int partition = topic.append(null, key, "msg-0".getBytes()).partition();

        for (int i = 1; i < 10; i++) {
            assertThat(topic.append(null, key, ("msg-" + i).getBytes()).partition()).isEqualTo(partition);
        }

        List<Message> messages = topic.getPartition(partition).read(0, 10);
        assertThat(messages).hasSize(10);
        for (int i = 0; i < 10; i++) {
            assertThat(messages.get(i).offset()).isEqualTo(i);
            assertThat(messages.get(i).value()).isEqualTo(("msg-" + i).getBytes());
            assertThat(messages.get(i).key()).isEqualTo(key);
        }
    }

    @Test
    void requestedPartitionIsUsed() throws IOException {
        AppendResult result = topic.append(2, "customer-7".getBytes(), "hello".getBytes());

        assertThat(result.partition()).isEqualTo(2);
        assertThat(topic.getPartition(2).read(0, 1)).hasSize(1);
    }

    @Test
    void partitionsHaveIndependentOffsets() throws IOException {
        topic.append(0, null, "a".getBytes());
        topic.append(0, null, "b".getBytes());

        AppendResult result = topic.append(1, null, "c".getBytes());

        assertThat(result.offset()).isEqualTo(0);
    }

    @Test
    void invalidPartitionThrows() {
        assertThatThrownBy(() -> topic.append(5, null, "x".getBytes()))
                .isInstanceOf(PartitionNotFoundException.class);
        assertThatThrownBy(() -> topic.getPartition(-1))
                .isInstanceOf(PartitionNotFoundException.class);
    }
}