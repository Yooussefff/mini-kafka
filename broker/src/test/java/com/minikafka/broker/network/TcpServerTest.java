package com.minikafka.broker.network;

import com.minikafka.broker.topic.Topic;
import com.minikafka.broker.topic.TopicConfig;
import com.minikafka.broker.topic.TopicManager;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class TcpServerTest {

    @TempDir
    Path dataDir;

    private TopicManager topicManager;
    private TcpServer server;
    private int nextCorrelationId = 1;

    @BeforeEach
    void setUp() throws Exception {
        topicManager = new TopicManager(dataDir, 1_048_576, 100, 604_800_000L, 1_073_741_824L, 1);
        server = new TcpServer(0, new RequestDispatcher(topicManager));
        server.start();
    }

    @AfterEach
    void tearDown() {
        server.stop();
    }

    @Test
    void createTopicSucceeds() throws IOException {
        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.CREATE_TOPIC,
                    new CreateTopicRequest("orders", 3, -1, -1).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(topicManager.listTopics()).contains("orders");
            assertThat(topicManager.getTopic("orders").getPartitionCount()).isEqualTo(3);
        }
    }

    @Test
    void createTopicTwiceReturnsTopicAlreadyExists() throws IOException {
        try (SocketChannel channel = connect()) {
            byte[] payload = new CreateTopicRequest("orders", -1, -1, -1).toBytes();
            call(channel, ApiKey.CREATE_TOPIC, payload);

            ResponseFrame second = call(channel, ApiKey.CREATE_TOPIC, payload);

            assertThat(second.errorCode()).isEqualTo(ErrorCode.TOPIC_ALREADY_EXISTS);
        }
    }

    @Test
    void createTopicWithInvalidNameReturnsInvalidTopic() throws IOException {
        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.CREATE_TOPIC,
                    new CreateTopicRequest("../etc", -1, -1, -1).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.INVALID_TOPIC);
        }
    }

    @Test
    void unsupportedVersionIsRejected() throws IOException {
        try (SocketChannel channel = connect()) {
            send(channel, new RequestFrame(ApiKey.CREATE_TOPIC, (short) 5, 42, null));

            ResponseFrame response = readResponse(channel, ByteBuffer.allocate(1024));

            assertThat(response.correlationId()).isEqualTo(42);
            assertThat(response.errorCode()).isEqualTo(ErrorCode.UNSUPPORTED_VERSION);
        }
    }

    @Test
    void handlesTwoRequestsSentTogether() throws IOException {
        try (SocketChannel channel = connect()) {
            ByteBuffer first = FrameCodec.encodeRequest(new RequestFrame(ApiKey.METADATA, (short) 0, 1, null));
            ByteBuffer second = FrameCodec.encodeRequest(new RequestFrame(ApiKey.METADATA, (short) 0, 2, null));
            ByteBuffer both = ByteBuffer.allocate(first.remaining() + second.remaining());
            both.put(first).put(second).flip();
            while (both.hasRemaining()) {
                channel.write(both);
            }

            ByteBuffer in = ByteBuffer.allocate(1024);
            assertThat(readResponse(channel, in).correlationId()).isEqualTo(1);
            assertThat(readResponse(channel, in).correlationId()).isEqualTo(2);
        }
    }

    private ResponseFrame call(SocketChannel channel, ApiKey apiKey, byte[] payload) throws IOException {
        send(channel, new RequestFrame(apiKey, (short) 0, nextCorrelationId++, payload));
        return readResponse(channel, ByteBuffer.allocate(1024));
    }

    private SocketChannel connect() throws IOException {
        return SocketChannel.open(new InetSocketAddress("localhost", server.boundPort()));
    }

    private void send(SocketChannel channel, RequestFrame request) throws IOException {
        ByteBuffer buffer = FrameCodec.encodeRequest(request);
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private ResponseFrame readResponse(SocketChannel channel, ByteBuffer in) throws IOException {
        while (true) {
            in.flip();
            Optional<ResponseFrame> response = FrameCodec.decodeResponse(in);
            in.compact();
            if (response.isPresent()) {
                return response.get();
            }
            if (channel.read(in) == -1) {
                throw new IOException("Server closed the connection");
            }
        }
    }

    @Test
    void metadataWithEmptyListReturnsAllTopics() throws IOException {
        topicManager.createTopic("orders", new TopicConfig(null, null, 3));
        topicManager.createTopic("payments", new TopicConfig(null, null, 1));

        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.METADATA, new MetadataRequest(List.of()).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
            List<TopicMetadata> topics = MetadataResponse.fromBytes(response.payload()).topics();
            assertThat(topics).containsExactly(
                    new TopicMetadata("orders", ErrorCode.NONE, 3),
                    new TopicMetadata("payments", ErrorCode.NONE, 1));
        }
    }

    @Test
    void metadataReportsUnknownTopicPerTopic() throws IOException {
        topicManager.createTopic("orders", new TopicConfig(null, null, 2));

        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.METADATA,
                    new MetadataRequest(List.of("orders", "missing")).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
            List<TopicMetadata> topics = MetadataResponse.fromBytes(response.payload()).topics();
            assertThat(topics).containsExactly(
                    new TopicMetadata("missing", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0),
                    new TopicMetadata("orders", ErrorCode.NONE, 2));
        }
    }


    @Test
    void listOffsetsReturnsEarliestAndLatest() throws IOException {
        topicManager.createTopic("orders", new TopicConfig(null, null, 1));
        Topic topic = topicManager.getTopic("orders");
        topic.append(0, null, "a".getBytes());
        topic.append(0, null, "b".getBytes());
        topic.append(0, null, "c".getBytes());

        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.LIST_OFFSETS,
                    new ListOffsetsRequest("orders", 0).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
            ListOffsetsResponse offsets = ListOffsetsResponse.fromBytes(response.payload());
            assertThat(offsets.earliestOffset()).isEqualTo(0);
            assertThat(offsets.latestOffset()).isEqualTo(3);
        }
    }

    @Test
    void listOffsetsForUnknownTopicReturnsError() throws IOException {
        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.LIST_OFFSETS,
                    new ListOffsetsRequest("missing", 0).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
    }

    @Test
    void listOffsetsForUnknownPartitionReturnsError() throws IOException {
        topicManager.createTopic("orders", new TopicConfig(null, null, 2));

        try (SocketChannel channel = connect()) {
            ResponseFrame response = call(channel, ApiKey.LIST_OFFSETS,
                    new ListOffsetsRequest("orders", 5).toBytes());

            assertThat(response.errorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
    }
}