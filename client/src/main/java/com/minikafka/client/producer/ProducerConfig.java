package com.minikafka.client.producer;

public record ProducerConfig(String host, int port, int batchSize, long lingerMs, int retries,
                             long retryBackoffMs, long requestTimeoutMs) {

    public static ProducerConfig defaults(String host, int port) {
        return new ProducerConfig(host, port, 100, 5, 3, 100, 30_000);
    }
}
