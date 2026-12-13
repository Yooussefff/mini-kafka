package com.minikafka.broker.scheduler;

import com.minikafka.broker.exception.OffsetOutOfRangeException;
import com.minikafka.broker.message.Message;
import com.minikafka.broker.storage.Segment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SegmentTest {

    @TempDir
    Path tempDir;

    private Path path;
    private Segment log;

    @BeforeEach
    void setUp() throws IOException {
        path = tempDir.resolve("00000000000000000000.log");
        log = new Segment(tempDir, 0, 1);
    }

    @AfterEach
    void tearDown() throws IOException {
        log.close();
    }

    @Test
    void firstAppendReturnsOffsetZero() throws IOException {

        long offset = log.append("Hello".getBytes());
        assertThat(offset).isEqualTo(0);

    }

    @Test
    void offsetIncreaseByOneAfterAppend() throws IOException {

        long firstOffset = log.append("Hello".getBytes());
        long secondOffset = log.append("World".getBytes());
        long thirdOffset = log.append("Hello".getBytes());

        assertThat(firstOffset).isEqualTo(0);
        assertThat(secondOffset).isEqualTo(1);
        assertThat(thirdOffset).isEqualTo(2);
    }

    @Test
    void readReturnSameMessagesByOrder() throws IOException {

        log.append("Hello".getBytes());
        log.append("World".getBytes());


        List<Message> messages = log.read(0, 2);

        assertThat(messages).hasSize(2);
        assertThat(messages.get(0).offset()).isEqualTo(0);
        assertThat(messages.get(1).offset()).isEqualTo(1);
        assertThat(messages.get(0).value()).isEqualTo("Hello".getBytes());
        assertThat(messages.get(1).value()).isEqualTo("World".getBytes());

    }



    @Test
    void readFromMiddle() throws IOException {

        log.append("Hello".getBytes());
        log.append("World".getBytes());
        log.append("Hi".getBytes());

        List<Message>messages = log.read(1, 2);

        assertThat(messages).hasSize(2);
        assertThat(messages.get(0).offset()).isEqualTo(1);
        assertThat(messages.get(1).offset()).isEqualTo(2);
        assertThat(messages.get(0).value()).isEqualTo("World".getBytes());
        assertThat(messages.get(1).value()).isEqualTo("Hi".getBytes());

    }


    @Test
    void readReturnsAtMostMaxMessages() throws IOException {
        log.append("Hello".getBytes());
        log.append("World".getBytes());
        log.append("Hi".getBytes());
        log.append("Bye".getBytes());
        log.append("try".getBytes());

        List<Message>messages = log.read(1, 3);
        assertThat(messages).hasSize(3);

    }

    @Test
    void readFromLastOffsetReturnEmptyList() throws IOException {
        log.append("Hello".getBytes());

        List<Message>messages = log.read(1, 2);
        assertThat(messages).isEmpty();
    }


    @Test
    void readWithMaxMessageZeroThrowsException() throws IOException {
        log.append("Hello".getBytes());

        assertThatThrownBy(() -> log.read(0, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readWithOffsetNegativeThrowsException() throws IOException {
        log.append("Hello".getBytes());

        assertThatThrownBy(() -> log.read(-1, 1)).isInstanceOf(OffsetOutOfRangeException.class);
    }

    @Test
    void readWithOffsetBiggerThanNumberOfMessagesThrowsException() throws IOException {
        log.append("Hello".getBytes());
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
                            offsets.add(log.append("msg".getBytes()));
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
        log.append("Hello".getBytes());
        log.append("World".getBytes());

        log.close();
        log = new Segment(tempDir, 0, 1);

        List<Message> messages = log.read(0, 2);
        assertThat(messages).hasSize(2);
        assertThat(messages.get(0).offset()).isEqualTo(0);
        assertThat(messages.get(1).offset()).isEqualTo(1);
        assertThat(messages.get(0).value()).isEqualTo("Hello".getBytes());
        assertThat(messages.get(1).value()).isEqualTo("World".getBytes());
        assertThat(log.append("Again".getBytes())).isEqualTo(2);
    }

    @Test
    void recoveryTruncatesPartialMessage() throws IOException {
        log.append("Hello".getBytes());
        log.append("World".getBytes());
        log.close();

        long sizeBefore = Files.size(path);
        Files.write(path, new byte[]{1, 2, 3}, StandardOpenOption.APPEND);

        log = new Segment(tempDir, 0, 1);

        assertThat(log.read(0, 10)).hasSize(2);
        assertThat(Files.size(path)).isEqualTo(sizeBefore);
    }

    @Test
    void recoveryDetectsCorruptedMessage() throws IOException {
        log.append("Hello".getBytes());
        long secondMessageStart = Files.size(path);
        log.append("World".getBytes());
        log.close();

        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap("X".getBytes()), Files.size(path) - 1);
        }

        log = new Segment(tempDir, 0, 1);

        assertThat(log.read(0, 10)).hasSize(1);
        assertThat(Files.size(path)).isEqualTo(secondMessageStart);
    }
}
