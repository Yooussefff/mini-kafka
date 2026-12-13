package com.minikafka.broker.api.dto.response;

public record ProduceResponse(int partition, long offset) {}
