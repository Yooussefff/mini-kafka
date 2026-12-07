package com.minikafka.broker.topic;

import com.minikafka.broker.exception.InvalidTopicNameException;
import com.minikafka.broker.exception.TopicAlreadyExistsException;
import com.minikafka.broker.exception.TopicNotFoundException;
import com.minikafka.broker.log.Log;
import com.minikafka.broker.log.SegmentedLog;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

@Component
public class TopicManager {
    private final Map<String, SegmentedLog>topics = new HashMap<>();

    private final Object lock = new Object();

    private final Path dataDir;
    private final int flushEveryMessages;
    private final int segmentBytes;

    private static final Pattern VALID_TOPIC = Pattern.compile("[a-zA-Z0-9_-]+");

    private final int retentionMs;
    private final int retentionBytes;


    public TopicManager(@Value("${minikafka.broker.data-dir}")Path dataDir, @Value("${minikafka.broker.log.segment-bytes}") int segmentBytes, @Value("${minikafka.broker.log.flush-every-messages}") int flushEveryMessages, @Value("${minikafka.broker.log.retention-check-interval-ms}") int retentionMs, @Value("${minikafka.broker.log.retention-bytes}") int retentionBytes) throws IOException {
        this.dataDir = dataDir;
        this.flushEveryMessages = flushEveryMessages;
        this.segmentBytes = segmentBytes;

        this.retentionMs = retentionMs;
        this.retentionBytes = retentionBytes;

        Files.createDirectories(dataDir);
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dataDir)) {
            for (Path entry : entries) {
                if(Files.isDirectory(entry)) {
                    String topic = entry.getFileName().toString();
                    topics.put(topic, new SegmentedLog(entry, segmentBytes, flushEveryMessages));
                }
            }
        }
    }

    public void createTopic(String topic) throws IOException {
        synchronized (lock) {

            if (topics.containsKey(topic)) {
                throw new TopicAlreadyExistsException(topic);
            }

            if (!VALID_TOPIC.matcher(topic).matches()) {
                throw new InvalidTopicNameException(topic);
            }

            topics.put(topic,  new SegmentedLog(dataDir.resolve(topic), segmentBytes, flushEveryMessages));
        }
    }

    public Log getLog(String topic) {
        synchronized (lock) {

            if (!topics.containsKey(topic)) {
                throw new TopicNotFoundException(topic);
            }

            return topics.get(topic);
        }
    }

    public Set<String> listTopics() {
        synchronized (lock) {
            return Set.copyOf(topics.keySet());
        }
    }

    public void flushAll() throws IOException {
        synchronized (lock) {
            for (Log log : topics.values()) {
                log.flush();
            }
        }
    }

    public void applyRetention() throws IOException {
        synchronized (lock) {
            for (SegmentedLog log : topics.values()) {
                log.deleteSegmentsOlderThan(retentionMs);
                log.deleteSegmentsUntilSizeBelow(retentionBytes);
            }
        }
    }
}
