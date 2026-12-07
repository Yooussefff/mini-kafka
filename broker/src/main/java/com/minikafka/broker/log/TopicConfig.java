package com.minikafka.broker.log;

public record TopicConfig(Long retentionMs, Long retentionBytes) {}
