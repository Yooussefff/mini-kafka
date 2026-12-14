package com.minikafka.client.consumer;

public record ConsumerRecord(String topic, int partition, long offset, long timestamp, byte[] key, byte[] value) {}
