package com.minikafka.client.admin;

import com.minikafka.client.BrokerException;
import com.minikafka.client.network.NetworkClient;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.CreateTopicRequest;
import com.minikafka.common.protocol.api.MetadataRequest;
import com.minikafka.common.protocol.api.MetadataResponse;
import com.minikafka.common.protocol.api.TopicMetadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class AdminClient implements AutoCloseable {

    private static final long REQUEST_TIMEOUT_MS = 30_000;

    private final NetworkClient networkClient;

    public AdminClient(String host, int port) throws IOException {
        this.networkClient = new NetworkClient(host, port, REQUEST_TIMEOUT_MS);
    }

    public void createTopic(String name, int partitions, long retentionMs, long retentionBytes) {
        call(ApiKey.CREATE_TOPIC, new CreateTopicRequest(name, partitions, retentionMs, retentionBytes).toBytes());
    }

    public List<TopicInfo> listTopics() {
        ResponseFrame response = call(ApiKey.METADATA, new MetadataRequest(List.of()).toBytes());
        List<TopicInfo> topics = new ArrayList<>();
        for (TopicMetadata topic : MetadataResponse.fromBytes(response.payload()).topics()) {
            topics.add(new TopicInfo(topic.name(), topic.partitionCount()));
        }
        return topics;
    }

    @Override
    public void close() {
        networkClient.close();
    }

    private ResponseFrame call(ApiKey apiKey, byte[] payload) {
        ResponseFrame response = networkClient.send(apiKey, payload).join();
        if (response.errorCode() != ErrorCode.NONE) {
            throw new BrokerException(response.errorCode());
        }
        return response;
    }
}
