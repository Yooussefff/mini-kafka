package com.minikafka.client.producer;

import com.minikafka.client.BrokerException;
import com.minikafka.client.network.NetworkClient;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.ProduceRecord;
import com.minikafka.common.protocol.api.ProduceRequest;
import com.minikafka.common.protocol.api.ProduceResponse;
import com.minikafka.common.protocol.api.ProduceResult;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public class Producer implements AutoCloseable {

    private final NetworkClient networkClient;

    public Producer(String host, int port) throws IOException {
        this.networkClient = new NetworkClient(host, port);
    }

    public CompletableFuture<RecordMetadata> send(String topic, byte[] key, byte[] value) {
        return send(topic, null, key, value);
    }

    public CompletableFuture<RecordMetadata> send(String topic, Integer partition, byte[] key, byte[] value) {
        ProduceRecord record = new ProduceRecord(partition == null ? -1 : partition, key, value);
        byte[] payload = new ProduceRequest(topic, List.of(record)).toBytes();
        return networkClient.send(ApiKey.PRODUCE, payload)
                .thenApply(response -> toRecordMetadata(topic, response));
    }

    @Override
    public void close() {
        networkClient.close();
    }

    private static RecordMetadata toRecordMetadata(String topic, ResponseFrame response) {
        if (response.errorCode() != ErrorCode.NONE) {
            throw new BrokerException(response.errorCode());
        }
        ProduceResult result = ProduceResponse.fromBytes(response.payload()).results().get(0);
        return new RecordMetadata(topic, result.partition(), result.offset());
    }
}
