package com.minikafka.broker.storage;

import com.minikafka.broker.exception.OffsetOutOfRangeException;
import com.minikafka.broker.message.Message;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SegmentedLogTest {

    @TempDir
    Path tempDir;

    private SegmentedLog log;

    @BeforeEach
    void setUp() throws IOException {
        log = new SegmentedLog(tempDir.resolve("topic"), 100, 1, Long.MAX_VALUE, Long.MAX_VALUE);
    }

    @AfterEach
    void tearDown() throws IOException {
        log.close();
    }

    private void reopenWithRetention(long retentionMs, long retentionBytes) throws IOException {
        log.close();
        log = new SegmentedLog(tempDir.resolve("topic"), 100, 1, retentionMs, retentionBytes);
    }

    @Test
    void firstAppendReturnsOffsetZero() throws IOException {
        long offset = log.append(null, "Hello".getBytes());
        assertThat(offset).isEqualTo(0);
    }

    @Test
    void offsetIncreaseByOneAfterAppend() throws IOException {
        long firstOffset = log.append(null, "Hello".getBytes());
        long secondOffset = log.append(null, "World".getBytes());
        long thirdOffset = log.append(null, "Hello".getBytes());

        assertThat(firstOffset).isEqualTo(0);
        assertThat(secondOffset).isEqualTo(1);
        assertThat(thirdOffset).isEqualTo(2);
    }

    @Test
    void readReturnSameMessagesByOrder() throws IOException {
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
    void readFromMiddle() throws IOException {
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
    void readReturnsAtMostMaxMessages() throws IOException {
        log.append(null, "Hello".getBytes());
        log.append(null, "World".getBytes());
        log.append(null, "Hi".getBytes());
        log.append(null, "Bye".getBytes());
        log.append(null, "try".getBytes());

        List<Message> messages = log.read(1, 3);
        assertThat(messages).hasSize(3);
    }

    @Test
    void readFromLastOffsetReturnEmptyList() throws IOException {
        log.append(null, "Hello".getBytes());

        List<Message> messages = log.read(1, 2);
        assertThat(messages).isEmpty();
    }

    @Test
    void readWithMaxMessageZeroThrowsException() throws IOException {
        log.append(null, "Hello".getBytes());

        assertThatThrownBy(() -> log.read(0, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readWithOffsetNegativeThrowsException() throws IOException {
        log.append(null, "Hello".getBytes());

        assertThatThrownBy(() -> log.read(-1, 1)).isInstanceOf(OffsetOutOfRangeException.class);
    }

    @Test
    void readWithOffsetBiggerThanNumberOfMessagesThrowsException() throws IOException {
        log.append(null, "Hello".getBytes());

        assertThatThrownBy(() -> log.read(2, 10)).isInstanceOf(OffsetOutOfRangeException.class);
    }

    @Test
    void concurrentAppendsProduceUniqueOffsets() throws IOException {
        int threads = 10;
        int appendsPerThread = 1000;
        int total = threads * appendsPerThread;

        Set<Long> offsets = ConcurrentHashMap.newKeySet();

        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            for (int t = 0; t < threads; t++) {
                executor.submit(() -> {
                    for (int i = 0; i < appendsPerThread; i++) {
                        try {
                            offsets.add(log.append(null, "msg".getBytes()));
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
            }
        }

        assertThat(offsets).hasSize(total);
        assertThat(log.read(0, total)).hasSize(total);
    }

    @Test
    void messageSurviveAfterReopen() throws IOException {
        for (int i = 0; i < 6; i++) {
            log.append(null, ("msg-" + i).getBytes());
        }

        log.close();
        log = new SegmentedLog(tempDir.resolve("topic"), 100, 1, Long.MAX_VALUE, Long.MAX_VALUE);

        List<Message> messages = log.read(0, 6);
        assertThat(messages).hasSize(6);

        try (Stream<Path> files = Files.list(tempDir.resolve("topic"))) {
            long logFiles = files.filter(f -> f.toString().endsWith(".log")).count();
            assertThat(logFiles).isGreaterThan(1);
        }

        assertThat(log.append(null, "Again".getBytes())).isEqualTo(6);
    }

    @Test
    void keySurvivesReopen() throws IOException {
        log.append("customer-7".getBytes(), "Hello".getBytes());
        log.append(null, "World".getBytes());

        log.close();
        log = new SegmentedLog(tempDir.resolve("topic"), 100, 1, Long.MAX_VALUE, Long.MAX_VALUE);

        List<Message> messages = log.read(0, 2);
        assertThat(messages.get(0).key()).isEqualTo("customer-7".getBytes());
        assertThat(messages.get(1).key()).isNull();
    }

    @Test
    void deletesSegmentsOlderThanRetention() throws IOException {
        reopenWithRetention(1000, Long.MAX_VALUE);

        for (int i = 0; i < 10; i++) {
            log.append(null, ("msg-" + i).getBytes());
        }

        Path topicDir = tempDir.resolve("topic");
        Path firstLog = topicDir.resolve("00000000000000000000.log");
        Path firstIndex = topicDir.resolve("00000000000000000000.index");

        Files.setLastModifiedTime(firstLog, FileTime.fromMillis(0));

        log.deleteSegmentsOlderThanThreShold();

        assertThat(firstLog).doesNotExist();
        assertThat(firstIndex).doesNotExist();
        assertThatThrownBy(() -> log.read(0, 1)).isInstanceOf(OffsetOutOfRangeException.class);
    }

    @Test
    void neverDeletesActiveSegment() throws IOException {
        reopenWithRetention(1000, Long.MAX_VALUE);

        log.append(null, "hello".getBytes());

        Path firstLog = tempDir.resolve("topic").resolve("00000000000000000000.log");
        Files.setLastModifiedTime(firstLog, FileTime.fromMillis(0));

        log.deleteSegmentsOlderThanThreShold();

        assertThat(firstLog).exists();
        assertThat(log.read(0, 1)).hasSize(1);
    }

    @Test
    void deletesOldestSegmentsWhenTotalSizeExceedsLimit() throws IOException {
        reopenWithRetention(Long.MAX_VALUE, 200);

        for (int i = 0; i < 10; i++) {
            log.append(null, ("msg-" + i).getBytes());
        }

        Path firstLog = tempDir.resolve("topic").resolve("00000000000000000000.log");

        log.deleteSegmentsUntilSizeBelowThreShold();

        assertThat(firstLog).doesNotExist();
        assertThat(log.read(9, 1)).hasSize(1);
    }
}