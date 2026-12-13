package com.minikafka.common.protocol.api;

public record ProduceRecord(int partition, byte[] key, byte[] value) {}
