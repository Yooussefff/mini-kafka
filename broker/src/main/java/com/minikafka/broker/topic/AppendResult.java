package com.minikafka.broker.topic;

public record AppendResult(int partition, long offset) {}
