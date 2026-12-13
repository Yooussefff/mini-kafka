package com.minikafka.broker.scheduler;

import com.minikafka.broker.topic.TopicManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class RetentionScheduler {

    private static final Logger logger = LoggerFactory.getLogger(RetentionScheduler.class);
    private final TopicManager topicManager;

    public RetentionScheduler(TopicManager topicManager) {this.topicManager = topicManager;}

    @Scheduled(fixedRateString = "${minikafka.broker.log.retention-check-interval-ms}")
    public void applyRetention() {
        try {
            topicManager.applyRetention();
        }catch (Exception e){
            logger.error("Failed to apply retention", e);
        }
    }

}
