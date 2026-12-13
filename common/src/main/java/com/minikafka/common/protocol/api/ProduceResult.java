package com.minikafka.common.protocol.api;

public record ProduceResult(int partition, long offset) {}
