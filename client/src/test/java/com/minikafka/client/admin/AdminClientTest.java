package com.minikafka.client.admin;

import com.minikafka.client.BrokerException;
import com.minikafka.client.FakeServer;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.CreateTopicRequest;
import com.minikafka.common.protocol.api.CreateTopicResponse;
import com.minikafka.common.protocol.api.MetadataRequest;
import com.minikafka.common.protocol.api.MetadataResponse;
import com.minikafka.common.protocol.api.TopicMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AdminClientTest {

    private FakeServer server;
    private int port;

    @BeforeEach
    void setUp() throws IOException {
        server = new FakeServer();
        port = server.port();
    }

    @AfterEach
    void tearDown() throws IOException {
        server.close();
    }

    @Test
    void createTopicSendsTheRequest() throws IOException {
        AtomicReference<RequestFrame> received = new AtomicReference<>();
        server.serve(request -> {
            received.set(request);
            return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new CreateTopicResponse().toBytes());
        });

        try (AdminClient admin = new AdminClient("localhost", port)) {
            admin.createTopic("orders", 3, 60_000L, -1L);
        }

        assertThat(received.get().apiKey()).isEqualTo(ApiKey.CREATE_TOPIC);
        assertThat(CreateTopicRequest.fromBytes(received.get().payload()))
                .isEqualTo(new CreateTopicRequest("orders", 3, 60_000L, -1L));
    }

    @Test
    void createTopicErrorThrowsBrokerException() throws IOException {
        server.serve(request -> new ResponseFrame(request.correlationId(), ErrorCode.TOPIC_ALREADY_EXISTS, null));

        try (AdminClient admin = new AdminClient("localhost", port)) {
            assertThatThrownBy(() -> admin.createTopic("orders", -1, -1L, -1L))
                    .isInstanceOfSatisfying(BrokerException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TOPIC_ALREADY_EXISTS));
        }
    }

    @Test
    void listTopicsAsksForAllTopics() throws IOException {
        AtomicReference<RequestFrame> received = new AtomicReference<>();
        server.serve(request -> {
            received.set(request);
            MetadataResponse response = new MetadataResponse(List.of(
                    new TopicMetadata("orders", ErrorCode.NONE, 3),
                    new TopicMetadata("payments", ErrorCode.NONE, 1)));
            return new ResponseFrame(request.correlationId(), ErrorCode.NONE, response.toBytes());
        });

        try (AdminClient admin = new AdminClient("localhost", port)) {
            List<TopicInfo> topics = admin.listTopics();

            assertThat(topics).containsExactly(new TopicInfo("orders", 3), new TopicInfo("payments", 1));
        }
        assertThat(received.get().apiKey()).isEqualTo(ApiKey.METADATA);
        assertThat(MetadataRequest.fromBytes(received.get().payload()).topics()).isEmpty();
    }
}
