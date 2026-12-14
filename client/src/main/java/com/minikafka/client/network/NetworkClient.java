package com.minikafka.client.network;

import com.minikafka.common.protocol.ApiKey;
import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

public class NetworkClient implements AutoCloseable {

    private static final int INITIAL_BUFFER_SIZE = 64 * 1024;

    private final String host;
    private final int port;
    private final long requestTimeoutMs;
    private final AtomicInteger nextCorrelationId = new AtomicInteger();
    private final Object lock = new Object();
    private Connection connection;
    private boolean closed;

    public NetworkClient(String host, int port, long requestTimeoutMs) throws IOException {
        this.host = host;
        this.port = port;
        this.requestTimeoutMs = requestTimeoutMs;
        synchronized (lock) {
            connection = connect();
        }
    }

    public static boolean isRetriable(Throwable error) {
        Throwable cause = error instanceof CompletionException ? error.getCause() : error;
        return cause instanceof IOException || cause instanceof TimeoutException;
    }

    public CompletableFuture<ResponseFrame> send(ApiKey apiKey, byte[] payload) {
        int correlationId = nextCorrelationId.incrementAndGet();
        CompletableFuture<ResponseFrame> future = new CompletableFuture<>();
        ByteBuffer buffer = FrameCodec.encodeRequest(new RequestFrame(apiKey, (short) 0, correlationId, payload));
        Connection current = null;
        IOException failure = null;

        synchronized (lock) {
            if (closed) {
                future.completeExceptionally(new IOException("Client is closed"));
                return future;
            }
            try {
                if (connection == null) {
                    connection = connect();
                }
                current = connection;
                current.pending().put(correlationId, future);
                while (buffer.hasRemaining()) {
                    current.channel().write(buffer);
                }
            } catch (IOException e) {
                failure = e;
            }
        }

        if (failure != null) {
            if (current != null) {
                disconnect(current, failure);
            }
            future.completeExceptionally(failure);
            return future;
        }

        Map<Integer, CompletableFuture<ResponseFrame>> pending = current.pending();
        future.orTimeout(requestTimeoutMs, TimeUnit.MILLISECONDS)
                .whenComplete((response, error) -> pending.remove(correlationId));
        return future;
    }

    @Override
    public void close() {
        Connection current;
        synchronized (lock) {
            closed = true;
            current = connection;
            connection = null;
        }
        if (current != null) {
            disconnect(current, new IOException("Client is closed"));
        }
    }

    private Connection connect() throws IOException {
        SocketChannel channel = SocketChannel.open(new InetSocketAddress(host, port));
        Connection created = new Connection(channel, new ConcurrentHashMap<>());
        Thread.ofVirtual().name("network-client-reader").start(() -> readLoop(created));
        return created;
    }

    private void readLoop(Connection conn) {
        ByteBuffer readBuffer = ByteBuffer.allocate(INITIAL_BUFFER_SIZE);
        Exception cause;
        try {
            while (true) {
                if (conn.channel().read(readBuffer) == -1) {
                    break;
                }
                readBuffer.flip();
                Optional<ResponseFrame> response;
                while ((response = FrameCodec.decodeResponse(readBuffer)).isPresent()) {
                    CompletableFuture<ResponseFrame> future = conn.pending().remove(response.get().correlationId());
                    if (future != null) {
                        future.complete(response.get());
                    }
                }
                readBuffer.compact();
                if (!readBuffer.hasRemaining()) {
                    readBuffer = growBuffer(readBuffer);
                }
            }
            cause = new IOException("Connection closed by broker");
        } catch (IOException | RuntimeException e) {
            cause = e;
        }
        disconnect(conn, cause);
    }

    private void disconnect(Connection conn, Exception cause) {
        synchronized (lock) {
            if (connection == conn) {
                connection = null;
            }
        }
        try {
            conn.channel().close();
        } catch (IOException ignored) {
        }
        for (Integer correlationId : conn.pending().keySet()) {
            CompletableFuture<ResponseFrame> future = conn.pending().remove(correlationId);
            if (future != null) {
                future.completeExceptionally(cause);
            }
        }
    }

    private static ByteBuffer growBuffer(ByteBuffer readBuffer) {
        ByteBuffer bigger = ByteBuffer.allocate(readBuffer.capacity() * 2);
        readBuffer.flip();
        bigger.put(readBuffer);
        return bigger;
    }

    private record Connection(SocketChannel channel, Map<Integer, CompletableFuture<ResponseFrame>> pending) {}
}
