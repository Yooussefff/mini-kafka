package com.minikafka.broker.log;

import com.minikafka.broker.exception.CorruptMessageException;
import com.minikafka.broker.exception.OffsetOutOfRangeException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static com.minikafka.broker.log.MessageCodec.MIN_MESSAGE_SIZE;

public class DiskLog implements Log {

    private final Path path;
    private final FileChannel fileChannel;
    private final List<Long> positions;
    private final Object lock;
    private final int flushEveryMessages;
    private int unflushedMessages = 0;

    public DiskLog(Path path, int flushEveryMessages) throws IOException {
        this.flushEveryMessages = flushEveryMessages;
        this.path = path;
        fileChannel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.READ);
        positions = new ArrayList<>();
        lock = new Object();

        recovery();
    }

    @Override
    public List<Message> read(long offset, int maxMessages) throws IOException {

        synchronized (lock) {

            if(maxMessages <= 0){
                throw new IllegalArgumentException("maxMessages must be greater than 0");
            }

            int size = positions.size();

            if (offset < 0 || offset > size) {
                throw new OffsetOutOfRangeException(offset,0,  size);
            }

            List<Message> messages = new ArrayList<>();
            while (messages.size() < maxMessages && offset < positions.size()) {
                long position = positions.get((int) offset++);
                messages.addLast(readAt(position));
            }

            return messages;
        }
    }

    @Override
    public long append(byte[] value) throws IOException {
        synchronized (lock) {

            Message message = new Message(positions.size(), value, Instant.now());
            long position = fileChannel.size();

            fileChannel.write(MessageCodec.encode(message), position);
            positions.add(position);
            unflushedMessages++;

            if(unflushedMessages >= flushEveryMessages){
                forceToDisk();
            }

            return message.offset();

        }
    }


    private Message readAt(long position) throws IOException {

        int size = readSize(position);
        ByteBuffer valueBuffer = ByteBuffer.allocate(size);
        fileChannel.read(valueBuffer, position + Integer.BYTES);

        return MessageCodec.decode(valueBuffer.flip());
    }

    private int readSize(long position) throws IOException {

        ByteBuffer sizeBuffer = ByteBuffer.allocate(Integer.BYTES);
        fileChannel.read(sizeBuffer, position);
        return sizeBuffer.flip().getInt();

    }

    private void recovery() throws IOException {

        long position = 0;
        while (position < fileChannel.size()) {
            if(fileChannel.size() - position < Integer.BYTES) {
                fileChannel.truncate(position);
                break;
            }
            int size = readSize(position);
            if(size < MIN_MESSAGE_SIZE || fileChannel.size() - position < Integer.BYTES + size) {
                fileChannel.truncate(position);
                break;
            }

            try {
                Message message = readAt(position);

            }catch (CorruptMessageException corruptMessageException){
                fileChannel.truncate(position);
                break;
            }
            positions.addLast(position);
            position += Integer.BYTES + size;
        }
    }

    public void flush() throws IOException {
        synchronized (lock) {
            if (unflushedMessages > 0) {
               forceToDisk();
            }
        }
    }


    private void forceToDisk() throws IOException {
        fileChannel.force(false);
        unflushedMessages = 0;
    }

    public void close() throws IOException {
        synchronized (lock) {
            fileChannel.force(false);
            fileChannel.close();
        }
    }
}
