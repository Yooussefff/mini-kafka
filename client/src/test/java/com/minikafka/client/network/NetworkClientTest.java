package com.minikafka.client.network;

import com.minikafka.client.FakeServer;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NetworkClientTest {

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
    void oneRequestGetsItsResponse() throws Exception {
        startEchoServer();

        try (NetworkClient client = new NetworkClient("localhost", port, 30_000)) {
            ResponseFrame response = client.send(ApiKey.METADATA, "hello".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(response.correlationId()).isEqualTo(1);
            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
            assertThat(response.payload()).isEqualTo("hello".getBytes());
        }
    }

    @Test
    void concurrentSendsAllCompleteWithTheirOwnResponse() throws Exception {
        startEchoServer();
        Map<String, CompletableFuture<ResponseFrame>> futures = new ConcurrentHashMap<>();

        try (NetworkClient client = new NetworkClient("localhost", port, 30_000)) {
            try (ExecutorService executor = Executors.newFixedThreadPool(10)) {
                for (int i = 0; i < 100; i++) {
                    String message = "message-" + i;
                    executor.submit(() -> futures.put(message, client.send(ApiKey.METADATA, message.getBytes())));
                }
            }

            Set<Integer> correlationIds = new HashSet<>();
            for (Map.Entry<String, CompletableFuture<ResponseFrame>> entry : futures.entrySet()) {
                ResponseFrame response = entry.getValue().get(5, TimeUnit.SECONDS);
                assertThat(new String(response.payload())).isEqualTo(entry.getKey());
                correlationIds.add(response.correlationId());
            }
            assertThat(futures).hasSize(100);
            assertThat(correlationIds).hasSize(100);
        }
    }

    @Test
    void responsesInReverseOrderStillMatchTheirRequests() throws Exception {
        Thread.ofVirtual().start(() -> {
            try (SocketChannel channel = server.accept()) {
                ByteBuffer in = ByteBuffer.allocate(1024);
                List<RequestFrame> requests = new ArrayList<>();
                for (int i = 0; i < 3; i++) {
                    requests.add(FakeServer.readRequest(channel, in));
                }
                for (RequestFrame request : requests.reversed()) {
                    FakeServer.write(channel, new ResponseFrame(request.correlationId(), ErrorCode.NONE, request.payload()));
                }
                FakeServer.readRequest(channel, in);
            } catch (IOException ignored) {
            }
        });

        try (NetworkClient client = new NetworkClient("localhost", port, 30_000)) {
            CompletableFuture<ResponseFrame> a = client.send(ApiKey.METADATA, "a".getBytes());
            CompletableFuture<ResponseFrame> b = client.send(ApiKey.METADATA, "b".getBytes());
            CompletableFuture<ResponseFrame> c = client.send(ApiKey.METADATA, "c".getBytes());

            assertThat(a.get(5, TimeUnit.SECONDS).payload()).isEqualTo("a".getBytes());
            assertThat(b.get(5, TimeUnit.SECONDS).payload()).isEqualTo("b".getBytes());
            assertThat(c.get(5, TimeUnit.SECONDS).payload()).isEqualTo("c".getBytes());
        }
    }

    @Test
    void pendingFuturesFailWhenServerClosesConnection() throws Exception {
        Thread.ofVirtual().start(() -> {
            try (SocketChannel channel = server.accept()) {
                FakeServer.readRequest(channel, ByteBuffer.allocate(1024));
            } catch (IOException ignored) {
            }
        });

        try (NetworkClient client = new NetworkClient("localhost", port, 30_000)) {
            CompletableFuture<ResponseFrame> future = client.send(ApiKey.METADATA, "a".getBytes());

            assertThat(future).failsWithin(Duration.ofSeconds(5));
        }
    }

    @Test
    void requestTimesOutAndLateResponseIsIgnored() throws Exception {
        Thread.ofVirtual().start(() -> {
            try (SocketChannel channel = server.accept()) {
                ByteBuffer in = ByteBuffer.allocate(1024);
                RequestFrame first = FakeServer.readRequest(channel, in);
                RequestFrame second = FakeServer.readRequest(channel, in);
                FakeServer.write(channel, new ResponseFrame(first.correlationId(), ErrorCode.NONE, first.payload()));
                FakeServer.write(channel, new ResponseFrame(second.correlationId(), ErrorCode.NONE, second.payload()));
                FakeServer.readRequest(channel, in);
            } catch (IOException ignored) {
            }
        });

        try (NetworkClient client = new NetworkClient("localhost", port, 200)) {
            CompletableFuture<ResponseFrame> first = client.send(ApiKey.METADATA, "first".getBytes());

            assertThatThrownBy(() -> first.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(TimeoutException.class);

            ResponseFrame second = client.send(ApiKey.METADATA, "second".getBytes()).get(5, TimeUnit.SECONDS);
            assertThat(second.payload()).isEqualTo("second".getBytes());
        }
    }

    @Test
    void nextSendReconnectsAfterServerDropsConnection() throws Exception {
        Thread.ofVirtual().start(() -> {
            try {
                try (SocketChannel first = server.accept()) {
                    FakeServer.readRequest(first, ByteBuffer.allocate(1024));
                }
                try (SocketChannel second = server.accept()) {
                    ByteBuffer in = ByteBuffer.allocate(1024);
                    RequestFrame request = FakeServer.readRequest(second, in);
                    FakeServer.write(second, new ResponseFrame(request.correlationId(), ErrorCode.NONE, request.payload()));
                    FakeServer.readRequest(second, in);
                }
            } catch (IOException ignored) {
            }
        });

        try (NetworkClient client = new NetworkClient("localhost", port, 30_000)) {
            CompletableFuture<ResponseFrame> dropped = client.send(ApiKey.METADATA, "a".getBytes());
            assertThatThrownBy(() -> dropped.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(IOException.class);

            ResponseFrame response = client.send(ApiKey.METADATA, "b".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(response.payload()).isEqualTo("b".getBytes());
        }
    }

    private void startEchoServer() {
        server.serve(request -> new ResponseFrame(request.correlationId(), ErrorCode.NONE, request.payload()));
    }
}
