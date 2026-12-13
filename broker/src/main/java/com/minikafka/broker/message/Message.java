package com.minikafka.broker.message;

import java.time.Instant;

public record Message(long offset, byte[] value, Instant timestamp, byte[] key) {}