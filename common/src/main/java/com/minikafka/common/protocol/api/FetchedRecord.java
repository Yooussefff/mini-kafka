package com.minikafka.common.protocol.api;

public record FetchedRecord(long offset, long timestamp, byte[] key, byte[] value) {}
