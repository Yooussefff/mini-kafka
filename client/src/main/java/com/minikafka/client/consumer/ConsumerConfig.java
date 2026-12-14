package com.minikafka.client.consumer;

public record ConsumerConfig(String host, int port, OffsetReset offsetReset, int maxPollRecords,
                             long retryBackoffMs, long requestTimeoutMs) {

    public static ConsumerConfig defaults(String host, int port) {
        return new ConsumerConfig(host, port, OffsetReset.LATEST, 100, 100, 30_000);
    }
}
