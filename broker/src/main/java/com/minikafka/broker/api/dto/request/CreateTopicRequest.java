package com.minikafka.broker.api.dto.request;

import com.minikafka.broker.topic.TopicConfig;

public record CreateTopicRequest(String name, TopicConfig topicConfig) {}