package com.minikafka.broker.storage;

import com.minikafka.broker.exception.CorruptMessageException;
import com.minikafka.broker.exception.OffsetOutOfRangeException;
import com.minikafka.broker.message.Message;
import com.minikafka.broker.message.MessageCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static com.minikafka.broker.message.MessageCodec.MIN_MESSAGE_SIZE;

public class Segment implements Log, AutoCloseable {

    private final Path path;
    private final Path indexPath;
    private final FileChannel fileChannel;
    private final FileChannel indexChannel;
    private final Object lock;
    private final int flushEveryMessages;
    private int unflushedMessages = 0;
    private final long baseOffset;


    public Segment(Path dir, long baseOffset, int flushEveryMessages) throws IOException {
        this.flushEveryMessages = flushEveryMessages;
        this.path = dir.resolve(String.format("%020d.log", baseOffset));
        this.baseOffset = baseOffset;
        fileChannel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.READ);
        Path indexPath = dir.resolve(String.format("%020d.index", baseOffset));
        this.indexPath = indexPath;
        indexChannel = FileChannel.open(indexPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.READ);
        lock = new Object();

        recovery();
    }

    @Override
    public List<Message> read(long offset, int maxMessages) throws IOException {

        synchronized (lock) {
            long relative = offset - baseOffset;
            if(maxMessages <= 0){
                throw new IllegalArgumentException("maxMessages must be greater than 0");
            }

            int size = Math.toIntExact(messageCount());

            if (relative < 0 || relative > size) {
                throw new OffsetOutOfRangeException(offset, baseOffset, baseOffset + size);
            }

            List<Message> messages = new ArrayList<>();
            while (messages.size() < maxMessages && relative < size) {
                long position = readPositionFromIndex(relative);
                messages.addLast(readAt(position));
                relative++;
            }

            return messages;
        }
    }

    @Override
    public long append(byte [] key, byte[] value) throws IOException {
        synchronized (lock) {

            Message message = new Message(messageCount() + baseOffset, value, Instant.now(), key);
            long position = fileChannel.size();

            fileChannel.write(MessageCodec.encode(message), position);
            writeIndexEntry(position);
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

        indexChannel.truncate(0);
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
            writeIndexEntry(position);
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
        indexChannel.force(false);
        unflushedMessages = 0;
    }

    public void close() throws IOException {
        synchronized (lock) {
            if (!fileChannel.isOpen()) {
                return;
            }
            fileChannel.force(false);
            indexChannel.force(false);
            fileChannel.close();
            indexChannel.close();
        }
    }

    public long getBaseOffset() {
        return baseOffset;
    }

    public long getNextOffset() throws IOException {
        return baseOffset + messageCount();
    }

    public long sizeInBytes() throws IOException {
        return fileChannel.size();
    }

    private long readPositionFromIndex(long relative) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
        indexChannel.read(buffer, relative * Long.BYTES);
        return buffer.flip().getLong();
    }

    private long messageCount() throws IOException {
        return indexChannel.size() / Long.BYTES;
    }


    private void writeIndexEntry(long position) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES);
        buf.putLong(position);
        buf.flip();
        indexChannel.write(buf, indexChannel.size());
    }


    public long lastModifiedMillis() throws IOException {
        return Files.getLastModifiedTime(path).toMillis();
    }

    public void delete() throws IOException {
        close();
        Files.deleteIfExists(path);
        Files.deleteIfExists(indexPath);
    }
}
