package com.minikafka.broker.topic;

import com.minikafka.broker.exception.InvalidTopicNameException;
import com.minikafka.broker.exception.TopicAlreadyExistsException;
import com.minikafka.broker.exception.TopicNotFoundException;
import com.minikafka.broker.log.DiskLog;
import com.minikafka.broker.log.Log;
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
    private final Map<String, Log>topics = new HashMap<>();

    private final Object lock = new Object();

    private final Path dataDir;
    private final int flushEveryMessages;

    private static final Pattern VALID_TOPIC = Pattern.compile("[a-zA-Z0-9_-]+");

    public TopicManager(@Value("${minikafka.broker.data-dir}")Path dataDir, @Value("${minikafka.broker.log.flush-every-messages}") int flushEveryMessages) throws IOException {
        this.dataDir = dataDir;
        this.flushEveryMessages = flushEveryMessages;

        Files.createDirectories(dataDir);
        try (DirectoryStream<Path> files = Files.newDirectoryStream(dataDir, "*.log")) {
            for (Path file : files) {
                String fileName = file.getFileName().toString();
                Path path = dataDir.resolve(fileName);
                String topic = fileName.substring(0, fileName.length() - ".log".length());
                topics.put(topic, new DiskLog(path, flushEveryMessages));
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

            Path path = dataDir.resolve(topic + ".log");
            topics.put(topic, new DiskLog(path, flushEveryMessages));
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
}
