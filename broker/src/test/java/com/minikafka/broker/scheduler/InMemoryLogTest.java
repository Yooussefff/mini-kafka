package com.minikafka.broker.storage;

import com.minikafka.broker.exception.OffsetOutOfRangeException;
import com.minikafka.broker.message.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class InMemoryLogTest {

    private InMemoryLog log;

    @BeforeEach
    public void setUp() {
        log = new InMemoryLog();
    }

    @Test
    void firstAppendReturnsOffsetZero() {
        long offset = log.append(null, "Hello".getBytes());
        assertThat(offset).isEqualTo(0);
    }

    @Test
    void offsetIncreaseByOneAfterAppend() {
        long firstOffset = log.append(null, "Hello".getBytes());
        long secondOffset = log.append(null, "World".getBytes());
        long thirdOffset = log.append(null, "Hello".getBytes());

        assertThat(firstOffset).isEqualTo(0);
        assertThat(secondOffset).isEqualTo(1);
        assertThat(thirdOffset).isEqualTo(2);
    }

    @Test
    void readReturnSameMessagesByOrder() {
        log.append(null, "Hello".getBytes());
        log.append(null, "World".getBytes());

        List<Message> messages = log.read(0, 2);

        assertThat(messages).hasSize(2);
        assertThat(messages.get(0).offset()).isEqualTo(0);
        assertThat(messages.get(1).offset()).isEqualTo(1);
        assertThat(messages.get(0).value()).isEqualTo("Hello".getBytes());
        assertThat(messages.get(1).value()).isEqualTo("World".getBytes());
    }

    @Test
    void readFromMiddle() {
        log.append(null, "Hello".getBytes());
        log.append(null, "World".getBytes());
        log.append(null, "Hi".getBytes());

        List<Message> messages = log.read(1, 2);

        assertThat(messages).hasSize(2);
        assertThat(messages.get(0).offset()).isEqualTo(1);
        assertThat(messages.get(1).offset()).isEqualTo(2);
        assertThat(messages.get(0).value()).isEqualTo("World".getBytes());
        assertThat(messages.get(1).value()).isEqualTo("Hi".getBytes());
    }

    @Test
    void readReturnsAtMostMaxMessages() {
        log.append(null, "Hello".getBytes());
        log.append(null, "World".getBytes());
        log.append(null, "Hi".getBytes());
        log.append(null, "Bye".getBytes());
        log.append(null, "try".getBytes());

        List<Message> messages = log.read(1, 3);
        assertThat(messages).hasSize(3);
    }

    @Test
    void readFromLastOffsetReturnEmptyList() {
        log.append(null, "Hello".getBytes());

        List<Message> messages = log.read(1, 2);
        assertThat(messages).isEmpty();
    }

    @Test
    void readWithMaxMessageZeroThrowsException() {
        log.append(null, "Hello".getBytes());

        assertThatThrownBy(() -> log.read(0, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readWithOffsetNegativeThrowsException() {
        log.append(null, "Hello".getBytes());

        assertThatThrownBy(() -> log.read(-1, 1)).isInstanceOf(OffsetOutOfRangeException.class);
    }

    @Test
    void readWithOffsetBiggerThanNumberOfMessagesThrowsException() {
        log.append(null, "Hello".getBytes());

        assertThatThrownBy(() -> log.read(2, 10)).isInstanceOf(OffsetOutOfRangeException.class);
    }

    @Test
    void concurrentAppendsProduceUniqueOffsets() {
        int threads = 10;
        int appendsPerThread = 1000;
        int total = threads * appendsPerThread;

        Set<Long> offsets = ConcurrentHashMap.newKeySet();

        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                executor.submit(() -> {
                    for (int i = 0; i < appendsPerThread; i++) {
                        offsets.add(log.append(null, "msg".getBytes()));
                    }
                });
            }
        }

        assertThat(offsets).hasSize(total);
        assertThat(log.read(0, total)).hasSize(total);
    }

    @Test
    void readReturnsKeyAndNullKey() {
        log.append("customer-7".getBytes(), "Hello".getBytes());
        log.append(null, "World".getBytes());

        List<Message> messages = log.read(0, 2);

        assertThat(messages.get(0).key()).isEqualTo("customer-7".getBytes());
        assertThat(messages.get(1).key()).isNull();
    }
}