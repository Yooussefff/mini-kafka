package com.minikafka.client.network;

import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class NetworkClientTest {

    private ServerSocketChannel server;
    private int port;

    @BeforeEach
    void setUp() throws IOException {
        server = ServerSocketChannel.open();
        server.bind(new InetSocketAddress("localhost", 0));
        port = ((InetSocketAddress) server.getLocalAddress()).getPort();
    }

    @AfterEach
    void tearDown() throws IOException {
        server.close();
    }

    @Test
    void oneRequestGetsItsResponse() throws Exception {
        startEchoServer();

        try (NetworkClient client = new NetworkClient("localhost", port)) {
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

        try (NetworkClient client = new NetworkClient("localhost", port)) {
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
                    requests.add(readRequest(channel, in));
                }
                for (RequestFrame request : requests.reversed()) {
                    write(channel, new ResponseFrame(request.correlationId(), ErrorCode.NONE, request.payload()));
                }
                readRequest(channel, in);
            } catch (IOException ignored) {
            }
        });

        try (NetworkClient client = new NetworkClient("localhost", port)) {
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
                readRequest(channel, ByteBuffer.allocate(1024));
            } catch (IOException ignored) {
            }
        });

        try (NetworkClient client = new NetworkClient("localhost", port)) {
            CompletableFuture<ResponseFrame> future = client.send(ApiKey.METADATA, "a".getBytes());

            assertThat(future).failsWithin(Duration.ofSeconds(5));
        }
    }

    private void startEchoServer() {
        Thread.ofVirtual().start(() -> {
            try (SocketChannel channel = server.accept()) {
                ByteBuffer in = ByteBuffer.allocate(64 * 1024);
                while (true) {
                    RequestFrame request = readRequest(channel, in);
                    write(channel, new ResponseFrame(request.correlationId(), ErrorCode.NONE, request.payload()));
                }
            } catch (IOException ignored) {
            }
        });
    }

    private RequestFrame readRequest(SocketChannel channel, ByteBuffer in) throws IOException {
        while (true) {
            in.flip();
            Optional<RequestFrame> request = FrameCodec.decodeRequest(in);
            in.compact();
            if (request.isPresent()) {
                return request.get();
            }
            if (channel.read(in) == -1) {
                throw new IOException("Client closed the connection");
            }
        }
    }

    private void write(SocketChannel channel, ResponseFrame response) throws IOException {
        ByteBuffer buffer = FrameCodec.encodeResponse(response);
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }
}
