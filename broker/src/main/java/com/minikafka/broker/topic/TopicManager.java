package com.minikafka.broker.topic;

import com.minikafka.broker.exception.InvalidTopicConfigException;
import com.minikafka.broker.exception.InvalidTopicNameException;
import com.minikafka.broker.exception.TopicAlreadyExistsException;
import com.minikafka.broker.exception.TopicNotFoundException;
import com.minikafka.broker.log.Log;
import com.minikafka.broker.log.SegmentedLog;
import com.minikafka.broker.log.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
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
    private final long defaultRetentionMs;
    private final long defaultRetentionBytes;


    public TopicManager(@Value("${minikafka.broker.data-dir}")Path dataDir, @Value("${minikafka.broker.log.segment-bytes}") int segmentBytes, @Value("${minikafka.broker.log.flush-every-messages}") int flushEveryMessages, @Value("${minikafka.broker.log.retention-ms}") long defaultRetentionMs,
                        @Value("${minikafka.broker.log.retention-bytes}") long defaultRetentionBytes) throws IOException {
        this.dataDir = dataDir;
        this.flushEveryMessages = flushEveryMessages;
        this.segmentBytes = segmentBytes;
        this.defaultRetentionMs = defaultRetentionMs;
        this.defaultRetentionBytes = defaultRetentionBytes;


        Files.createDirectories(dataDir);
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dataDir)) {
            for (Path entry : entries) {
                if(Files.isDirectory(entry)) {
                    String topic = entry.getFileName().toString();
                    topics.put(topic, openLog(entry, loadConfig(entry)));
                }
            }
        }
    }

    public void createTopic(String topic, TopicConfig config) throws IOException {
        synchronized (lock) {

            if (config == null) {
                config = new TopicConfig(null, null);
            }
            if ((config.retentionMs() != null && config.retentionMs() <= 0)
                    || (config.retentionBytes() != null && config.retentionBytes() <= 0)) {
                throw new InvalidTopicConfigException("retentionMs and retentionBytes must be greater than 0");
            }

            if (topics.containsKey(topic)) {
                throw new TopicAlreadyExistsException(topic);
            }

            if (!VALID_TOPIC.matcher(topic).matches()) {
                throw new InvalidTopicNameException(topic);
            }
            Path topicDir = dataDir.resolve(topic);
            Files.createDirectories(topicDir);
            saveConfig(topicDir, config);
            topics.put(topic,  openLog(topicDir, config));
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
                log.deleteSegmentsOlderThanThreShold();
                log.deleteSegmentsUntilSizeBelowThreShold();
            }
        }
    }

    private SegmentedLog openLog(Path topicDir, TopicConfig config) throws IOException {
        long ms = config.retentionMs() != null ? config.retentionMs() : defaultRetentionMs;
        long bytes = config.retentionBytes() != null ? config.retentionBytes() : defaultRetentionBytes;
        return new SegmentedLog(topicDir, segmentBytes, flushEveryMessages, ms, bytes);
    }


    private TopicConfig loadConfig(Path topicDir) throws IOException {
        Path file = topicDir.resolve("topic.properties");
        if (!Files.exists(file)) {
            return new TopicConfig(null, null);
        }

        Properties props = new Properties();
        try (Reader reader = Files.newBufferedReader(file)) {
            props.load(reader);
        }

        String ms = props.getProperty("retention.ms");
        String bytes = props.getProperty("retention.bytes");
        return new TopicConfig(
                ms != null ? Long.parseLong(ms) : null,
                bytes != null ? Long.parseLong(bytes) : null);
    }

    private void saveConfig(Path topicDir, TopicConfig config) throws IOException {
        Properties props = new Properties();
        if (config.retentionMs() != null) props.setProperty("retention.ms", config.retentionMs().toString());
        if (config.retentionBytes() != null) props.setProperty("retention.bytes", config.retentionBytes().toString());

        try (Writer writer = Files.newBufferedWriter(topicDir.resolve("topic.properties"))) {
            props.store(writer, null);
        }
    }
}
