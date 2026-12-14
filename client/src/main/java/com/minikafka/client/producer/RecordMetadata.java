package com.minikafka.client.producer;

public record RecordMetadata(String topic, int partition, long offset) {}
