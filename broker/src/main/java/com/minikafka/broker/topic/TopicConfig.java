package com.minikafka.broker.topic;

public record TopicConfig(Long retentionMs, Long retentionBytes, Integer partitions) {}
