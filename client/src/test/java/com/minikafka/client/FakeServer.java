package com.minikafka.client;

import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Optional;
import java.util.function.Function;

public class FakeServer implements AutoCloseable {

    private final ServerSocketChannel server;

    public FakeServer() throws IOException {
        server = ServerSocketChannel.open();
        server.bind(new InetSocketAddress("localhost", 0));
    }

    public int port() throws IOException {
        return ((InetSocketAddress) server.getLocalAddress()).getPort();
    }

    public SocketChannel accept() throws IOException {
        return server.accept();
    }

    public void serve(Function<RequestFrame, ResponseFrame> handler) {
        Thread.ofVirtual().start(() -> {
            try {
                while (true) {
                    SocketChannel channel = server.accept();
                    Thread.ofVirtual().start(() -> handle(channel, handler));
                }
            } catch (IOException ignored) {
            }
        });
    }

    private static void handle(SocketChannel channel, Function<RequestFrame, ResponseFrame> handler) {
        try (channel) {
            ByteBuffer in = ByteBuffer.allocate(64 * 1024);
            while (true) {
                RequestFrame request = readRequest(channel, in);
                ResponseFrame response = handler.apply(request);
                if (response != null) {
                    write(channel, response);
                }
            }
        } catch (IOException | RuntimeException ignored) {
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
    }

    public static RequestFrame readRequest(SocketChannel channel, ByteBuffer in) throws IOException {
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

    public static void write(SocketChannel channel, ResponseFrame response) throws IOException {
        ByteBuffer buffer = FrameCodec.encodeResponse(response);
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }
}
