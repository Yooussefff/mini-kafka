package com.minikafka.broker.api.dto.response;

public record PartitionMetadata(int id, long earliestOffset, long latestOffset) {}
