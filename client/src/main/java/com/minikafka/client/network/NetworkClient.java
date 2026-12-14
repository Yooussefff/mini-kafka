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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class NetworkClient implements AutoCloseable {

    private static final int INITIAL_BUFFER_SIZE = 64 * 1024;

    private final SocketChannel channel;
    private final AtomicInteger nextCorrelationId = new AtomicInteger();
    private final Map<Integer, CompletableFuture<ResponseFrame>> pending = new ConcurrentHashMap<>();
    private final Object writeLock = new Object();
    private ByteBuffer readBuffer = ByteBuffer.allocate(INITIAL_BUFFER_SIZE);
    private volatile boolean closed;

    public NetworkClient(String host, int port) throws IOException {
        this.channel = SocketChannel.open(new InetSocketAddress(host, port));
        Thread.ofVirtual().name("network-client-reader").start(this::readLoop);
    }

    public CompletableFuture<ResponseFrame> send(ApiKey apiKey, byte[] payload) {
        int correlationId = nextCorrelationId.incrementAndGet();
        CompletableFuture<ResponseFrame> future = new CompletableFuture<>();
        pending.put(correlationId, future);

        if (closed) {
            pending.remove(correlationId);
            future.completeExceptionally(new IOException("Client is closed"));
            return future;
        }

        ByteBuffer buffer = FrameCodec.encodeRequest(new RequestFrame(apiKey, (short) 0, correlationId, payload));
        try {
            synchronized (writeLock) {
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }
        } catch (IOException e) {
            pending.remove(correlationId);
            future.completeExceptionally(e);
        }
        return future;
    }

    @Override
    public void close() {
        shutdown(new IOException("Client is closed"));
    }

    private void readLoop() {
        Exception cause;
        try {
            while (true) {
                if (channel.read(readBuffer) == -1) {
                    break;
                }
                readBuffer.flip();
                Optional<ResponseFrame> response;
                while ((response = FrameCodec.decodeResponse(readBuffer)).isPresent()) {
                    complete(response.get());
                }
                readBuffer.compact();
                if (!readBuffer.hasRemaining()) {
                    growBuffer();
                }
            }
            cause = new IOException("Connection closed by broker");
        } catch (IOException | RuntimeException e) {
            cause = e;
        }
        shutdown(cause);
    }

    private void complete(ResponseFrame response) {
        CompletableFuture<ResponseFrame> future = pending.remove(response.correlationId());
        if (future != null) {
            future.complete(response);
        }
    }

    private void shutdown(Exception cause) {
        closed = true;
        try {
            channel.close();
        } catch (IOException ignored) {
        }
        for (Integer correlationId : pending.keySet()) {
            CompletableFuture<ResponseFrame> future = pending.remove(correlationId);
            if (future != null) {
                future.completeExceptionally(cause);
            }
        }
    }

    private void growBuffer() {
        ByteBuffer bigger = ByteBuffer.allocate(readBuffer.capacity() * 2);
        readBuffer.flip();
        bigger.put(readBuffer);
        readBuffer = bigger;
    }
}
