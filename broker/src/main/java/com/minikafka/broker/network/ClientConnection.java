package com.minikafka.broker.network;

import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.InvalidFrameException;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Optional;

public class ClientConnection implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ClientConnection.class);
    private static final int INITIAL_BUFFER_SIZE = 64 * 1024;

    private final SocketChannel channel;
    private ByteBuffer readBuffer = ByteBuffer.allocate(INITIAL_BUFFER_SIZE);

    public ClientConnection(SocketChannel channel) {
        this.channel = channel;
    }

    @Override
    public void run() {
        String remote = remoteAddress();
        log.info("Client connected from {}", remote);
        try (channel) {
            while (true) {
                int read = channel.read(readBuffer);
                if (read == -1) {
                    break;
                }
                readBuffer.flip();
                Optional<RequestFrame> request;
                while ((request = FrameCodec.decodeRequest(readBuffer)).isPresent()) {
                    handle(request.get());
                }
                readBuffer.compact();
                if (!readBuffer.hasRemaining()) {
                    growBuffer();
                }
            }
        } catch (InvalidFrameException e) {
            log.warn("Closing connection from {}: {}", remote, e.getMessage());
        } catch (IOException e) {
            log.debug("Connection from {} failed", remote, e);
        } catch (RuntimeException e) {
            log.warn("Unexpected error on connection from {}", remote, e);
        }
        log.info("Client disconnected from {}", remote);
    }

    private void handle(RequestFrame request) throws IOException {
        ResponseFrame response = new ResponseFrame(request.correlationId(), ErrorCode.NONE, null);
        write(FrameCodec.encodeResponse(response));
    }

    private void write(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private void growBuffer() {
        ByteBuffer bigger = ByteBuffer.allocate(readBuffer.capacity() * 2);
        readBuffer.flip();
        bigger.put(readBuffer);
        readBuffer = bigger;
    }

    private String remoteAddress() {
        try {
            return String.valueOf(channel.getRemoteAddress());
        } catch (IOException e) {
            return "unknown";
        }
    }
}