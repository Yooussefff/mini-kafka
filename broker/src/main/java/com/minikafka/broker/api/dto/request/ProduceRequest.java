package com.minikafka.broker.api.dto.request;

public record ProduceRequest(Integer partition, String value, String key) {}