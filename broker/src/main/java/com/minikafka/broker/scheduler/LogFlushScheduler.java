package com.minikafka.broker.scheduler;

import com.minikafka.broker.topic.TopicManager;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import org.slf4j.Logger;

@Component
public class LogFlushScheduler {

    private static final Logger logger = LoggerFactory.getLogger(LogFlushScheduler.class);
    private final TopicManager topicManager;

    public LogFlushScheduler(TopicManager topicManager) {
        this.topicManager = topicManager;
    }

    @Scheduled(fixedRateString = "${minikafka.broker.log.flush-interval-ms}")
    public void flush() {
        try {
            topicManager.flushAll();
        } catch (IOException e) {
            logger.error("Failed to flush logs", e);
        }
    }
}
