package com.minikafka.broker.network;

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
import java.nio.channels.SocketChannel;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class TcpServerTest {

    private TcpServer server;

    @BeforeEach
    void setUp() throws IOException {
        server = new TcpServer(0);
        server.start();
    }

    @AfterEach
    void tearDown() throws IOException {
        server.stop();
    }

    @Test
    void respondsWithSameCorrelationId() throws IOException {
        try (SocketChannel channel = connect()) {
            send(channel, new RequestFrame(ApiKey.METADATA, (short) 0, 42, null));

            ResponseFrame response = readResponse(channel, ByteBuffer.allocate(1024));

            assertThat(response.correlationId()).isEqualTo(42);
            assertThat(response.errorCode()).isEqualTo(ErrorCode.NONE);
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
}