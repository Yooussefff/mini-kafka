package com.minikafka.broker.network;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;

@Component
public class TcpServer {

    private static final Logger log = LoggerFactory.getLogger(TcpServer.class);

    private final int port;
    private ServerSocketChannel serverChannel;

    public TcpServer(@Value("${minikafka.broker.port}") int port) {
        this.port = port;
    }

    @PostConstruct
    public void start() throws IOException {
        serverChannel = ServerSocketChannel.open();
        serverChannel.bind(new InetSocketAddress(port));
        log.info("TCP server listening on port {}", port);
        Thread.ofVirtual().name("tcp-acceptor").start(this::acceptLoop);
    }

    @PreDestroy
    public void stop() throws IOException {
        if (serverChannel != null) {
            serverChannel.close();
        }
    }

    private void acceptLoop() {
        while (serverChannel.isOpen()) {
            try {
                SocketChannel client = serverChannel.accept();
                Thread.ofVirtual().start(new ClientConnection(client));
            } catch (ClosedChannelException e) {
                break;
            } catch (IOException e) {
                log.warn("Failed to accept connection", e);
            }
        }
        log.info("TCP server stopped");
    }

    public int boundPort() throws IOException {
        return ((InetSocketAddress) serverChannel.getLocalAddress()).getPort();
    }
}