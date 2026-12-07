package com.minikafka.broker.api.dto.request;

import com.minikafka.broker.log.TopicConfig;

public record CreateTopicRequest(String name, TopicConfig topicConfig) {}