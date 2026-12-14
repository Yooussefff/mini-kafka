package com.minikafka.client.consumer;

import com.minikafka.client.BrokerException;
import com.minikafka.client.network.NetworkClient;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.FetchRequest;
import com.minikafka.common.protocol.api.FetchResponse;
import com.minikafka.common.protocol.api.FetchedRecord;
import com.minikafka.common.protocol.api.ListOffsetsRequest;
import com.minikafka.common.protocol.api.ListOffsetsResponse;
import com.minikafka.common.protocol.api.MetadataRequest;
import com.minikafka.common.protocol.api.MetadataResponse;
import com.minikafka.common.protocol.api.TopicMetadata;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

public class Consumer implements AutoCloseable {

    private final NetworkClient networkClient;
    private final OffsetReset reset;
    private final int maxPollRecords;
    private final long retryBackoffMs;
    private final Map<TopicPartition, Long> positions = new LinkedHashMap<>();

    public Consumer(String host, int port) throws IOException {
        this(ConsumerConfig.defaults(host, port));
    }

    public Consumer(ConsumerConfig config) throws IOException {
        this.networkClient = new NetworkClient(config.host(), config.port(), config.requestTimeoutMs());
        this.reset = config.offsetReset();
        this.maxPollRecords = config.maxPollRecords();
        this.retryBackoffMs = config.retryBackoffMs();
    }

    public void assign(String topic) {
        ResponseFrame response = call(ApiKey.METADATA, new MetadataRequest(List.of(topic)).toBytes());
        TopicMetadata metadata = MetadataResponse.fromBytes(response.payload()).topics().get(0);
        if (metadata.errorCode() != ErrorCode.NONE) {
            throw new BrokerException(metadata.errorCode());
        }
        for (int partition = 0; partition < metadata.partitionCount(); partition++) {
            TopicPartition topicPartition = new TopicPartition(topic, partition);
            positions.put(topicPartition, resetOffset(topicPartition));
        }
    }

    public void seek(String topic, int partition, long offset) {
        TopicPartition topicPartition = assigned(topic, partition);
        positions.put(topicPartition, offset);
    }

    public long position(String topic, int partition) {
        return positions.get(assigned(topic, partition));
    }

    public List<ConsumerRecord> poll(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            List<ConsumerRecord> records = fetchOnce();
            if (!records.isEmpty()) {
                return records;
            }
            long remainingMs = Duration.ofNanos(deadline - System.nanoTime()).toMillis();
            if (remainingMs <= 0) {
                return records;
            }
            try {
                Thread.sleep(Math.min(retryBackoffMs, remainingMs));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return records;
            }
        }
    }

    @Override
    public void close() {
        networkClient.close();
    }

    private List<ConsumerRecord> fetchOnce() {
        Map<TopicPartition, CompletableFuture<ResponseFrame>> pending = new LinkedHashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : positions.entrySet()) {
            TopicPartition topicPartition = entry.getKey();
            FetchRequest request = new FetchRequest(topicPartition.topic(), topicPartition.partition(), entry.getValue(), maxPollRecords);
            pending.put(topicPartition, networkClient.send(ApiKey.FETCH, request.toBytes()));
        }

        Map<TopicPartition, ResponseFrame> responses = new LinkedHashMap<>();
        for (Map.Entry<TopicPartition, CompletableFuture<ResponseFrame>> entry : pending.entrySet()) {
            try {
                responses.put(entry.getKey(), entry.getValue().join());
            } catch (CompletionException e) {
                if (!NetworkClient.isRetriable(e)) {
                    throw e;
                }
            }
        }
        for (ResponseFrame response : responses.values()) {
            if (response.errorCode() != ErrorCode.NONE && response.errorCode() != ErrorCode.OFFSET_OUT_OF_RANGE) {
                throw new BrokerException(response.errorCode());
            }
        }

        List<ConsumerRecord> records = new ArrayList<>();
        for (Map.Entry<TopicPartition, ResponseFrame> entry : responses.entrySet()) {
            TopicPartition topicPartition = entry.getKey();
            ResponseFrame response = entry.getValue();
            if (response.errorCode() == ErrorCode.OFFSET_OUT_OF_RANGE) {
                positions.put(topicPartition, resetOffset(topicPartition));
                continue;
            }
            for (FetchedRecord record : FetchResponse.fromBytes(response.payload()).records()) {
                records.add(new ConsumerRecord(topicPartition.topic(), topicPartition.partition(),
                        record.offset(), record.timestamp(), record.key(), record.value()));
                positions.put(topicPartition, record.offset() + 1);
            }
        }
        return records;
    }

    private long resetOffset(TopicPartition topicPartition) {
        ListOffsetsRequest request = new ListOffsetsRequest(topicPartition.topic(), topicPartition.partition());
        ListOffsetsResponse offsets = ListOffsetsResponse.fromBytes(call(ApiKey.LIST_OFFSETS, request.toBytes()).payload());
        return reset == OffsetReset.EARLIEST ? offsets.earliestOffset() : offsets.latestOffset();
    }

    private ResponseFrame call(ApiKey apiKey, byte[] payload) {
        ResponseFrame response = networkClient.send(apiKey, payload).join();
        if (response.errorCode() != ErrorCode.NONE) {
            throw new BrokerException(response.errorCode());
        }
        return response;
    }

    private TopicPartition assigned(String topic, int partition) {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        if (!positions.containsKey(topicPartition)) {
            throw new IllegalStateException("Partition not assigned: " + topicPartition);
        }
        return topicPartition;
    }
}
