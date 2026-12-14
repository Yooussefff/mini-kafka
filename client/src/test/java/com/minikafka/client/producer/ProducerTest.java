package com.minikafka.client.producer;

import com.minikafka.client.BrokerException;
import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.ProduceRecord;
import com.minikafka.common.protocol.api.ProduceRequest;
import com.minikafka.common.protocol.api.ProduceResponse;
import com.minikafka.common.protocol.api.ProduceResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProducerTest {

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
    void sendCompletesWithPartitionAndOffsetFromBroker() throws Exception {
        startServer(request -> success(request, new ProduceResult(2, 41L)));

        try (Producer producer = new Producer("localhost", port)) {
            RecordMetadata metadata = producer.send("orders", "k".getBytes(), "v".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(metadata).isEqualTo(new RecordMetadata("orders", 2, 41L));
        }
    }

    @Test
    void twoSendsGetIncreasingOffsets() throws Exception {
        AtomicLong nextOffset = new AtomicLong();
        startServer(request -> success(request, new ProduceResult(0, nextOffset.getAndIncrement())));

        try (Producer producer = new Producer("localhost", port)) {
            RecordMetadata first = producer.send("orders", null, "a".getBytes()).get(5, TimeUnit.SECONDS);
            RecordMetadata second = producer.send("orders", null, "b".getBytes()).get(5, TimeUnit.SECONDS);

            assertThat(first.offset()).isEqualTo(0L);
            assertThat(second.offset()).isEqualTo(1L);
        }
    }

    @Test
    void errorFromBrokerFailsTheFutureWithBrokerException() throws Exception {
        startServer(request -> new ResponseFrame(request.correlationId(), ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null));

        try (Producer producer = new Producer("localhost", port)) {
            CompletableFuture<RecordMetadata> future = producer.send("missing", null, "a".getBytes());

            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOfSatisfying(BrokerException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
        }
    }

    @Test
    void nullKeyAndExplicitPartitionAreSentCorrectly() throws Exception {
        AtomicReference<RequestFrame> received = new AtomicReference<>();
        startServer(request -> {
            received.set(request);
            return success(request, new ProduceResult(3, 0L));
        });

        try (Producer producer = new Producer("localhost", port)) {
            producer.send("orders", 3, null, "v".getBytes()).get(5, TimeUnit.SECONDS);
        }

        assertThat(received.get().apiKey()).isEqualTo(ApiKey.PRODUCE);
        ProduceRequest request = ProduceRequest.fromBytes(received.get().payload());
        assertThat(request.topic()).isEqualTo("orders");
        assertThat(request.records()).hasSize(1);
        ProduceRecord record = request.records().get(0);
        assertThat(record.partition()).isEqualTo(3);
        assertThat(record.key()).isNull();
        assertThat(record.value()).isEqualTo("v".getBytes());
    }

    private static ResponseFrame success(RequestFrame request, ProduceResult result) {
        return new ResponseFrame(request.correlationId(), ErrorCode.NONE, new ProduceResponse(List.of(result)).toBytes());
    }

    private void startServer(Function<RequestFrame, ResponseFrame> handler) {
        Thread.ofVirtual().start(() -> {
            try (SocketChannel channel = server.accept()) {
                ByteBuffer in = ByteBuffer.allocate(64 * 1024);
                while (true) {
                    RequestFrame request = readRequest(channel, in);
                    write(channel, handler.apply(request));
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
