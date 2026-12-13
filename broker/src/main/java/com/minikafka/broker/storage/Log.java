package com.minikafka.broker.storage;

import com.minikafka.broker.message.Message;

import java.io.IOException;
import java.util.List;

public interface Log {
    public List<Message> read(long offset, int maxMessages) throws IOException;
    public long append(byte[] key, byte [] value) throws IOException;
    void flush() throws IOException;
}
