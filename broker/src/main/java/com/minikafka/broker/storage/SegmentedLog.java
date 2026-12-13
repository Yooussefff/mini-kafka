package com.minikafka.broker.storage;

import com.minikafka.broker.exception.OffsetOutOfRangeException;
import com.minikafka.broker.message.Message;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public class SegmentedLog implements Log {

    private final TreeMap<Long, Segment>segments = new TreeMap<>();
    private final long segmentBytes;
    private final Path dir;
    private final int flushEveryMessages;
    private Segment activeSegment;
    private final Object lock;
    private final long retentionMs;
    private final long maxBytes;

    public SegmentedLog(Path dir, long segmentBytes, int flushEveryMessages,
                        long retentionMs, long retentionBytes) throws IOException {
        this.segmentBytes = segmentBytes;
        this.dir = dir;
        this.flushEveryMessages = flushEveryMessages;
        lock = new Object();
        this.retentionMs = retentionMs;
        this.maxBytes = retentionBytes;


        Files.createDirectories(dir);
        try (DirectoryStream<Path> files = Files.newDirectoryStream(dir, "*.log")) {
            for (Path file : files) {
                String fileName = file.getFileName().toString();
                Path path = dir.resolve(fileName);
                String name = fileName.substring(0, fileName.length() - ".log".length());
                long baseOffset = Long.parseLong(name);
                Segment segment = new Segment(dir, baseOffset, flushEveryMessages);
                segments.put(baseOffset, segment);
            }
        }

        if(segments.isEmpty()){
            activeSegment = new Segment(dir, 0, flushEveryMessages);
            segments.put(0L, activeSegment);
        }
        else{
            activeSegment = segments.lastEntry().getValue();
        }
    }

    @Override
    public List<Message> read(long offset, int maxMessages) throws IOException {


        synchronized (lock) {

            if(maxMessages <= 0){
                throw new IllegalArgumentException("maxMessages must be greater than 0");
            }

            long lastOffset = offset;
            List<Message> messages = new ArrayList<>();

            while (messages.size() < maxMessages) {
                Map.Entry<Long, Segment> entry = segments.floorEntry(lastOffset);
                if (entry == null) {
                    throw new OffsetOutOfRangeException(offset, segments.firstKey(), activeSegment.getNextOffset());
                }
                Segment segment = entry.getValue();
                messages.addAll(segment.read(lastOffset, maxMessages - messages.size()));
                if(segment == activeSegment) {
                    break;
                }
                lastOffset = segment.getNextOffset();
            }
            return messages;
        }
    }

    @Override
    public long append(byte [] key, byte[] value) throws IOException {
        synchronized (lock) {
            if (activeSegment.sizeInBytes() >= segmentBytes) {
                long nextOffset = activeSegment.getNextOffset();
                activeSegment.flush();
                activeSegment = new Segment(dir, nextOffset, flushEveryMessages);
                segments.put(nextOffset, activeSegment);
            }
            return activeSegment.append(key, value);
        }
    }

    @Override
    public void flush() throws IOException {
        synchronized (lock) {
            activeSegment.flush();
        }
    }

    public Segment activeSegment(){
        return activeSegment;
    }

    public void close() throws IOException {
        synchronized (lock) {
            for (Segment segment : segments.values()) {
                segment.close();
            }
        }
    }


    public void deleteSegmentsOlderThanThreShold() throws IOException{
        synchronized (lock) {
            long now = System.currentTimeMillis();

            while (true) {
                Segment oldest = segments.firstEntry().getValue();

                if (oldest == activeSegment) {
                    break;
                }
                if (now - oldest.lastModifiedMillis() < retentionMs) {
                    break;
                }

                segments.pollFirstEntry();
                oldest.delete();
            }
        }
    }

    public void deleteSegmentsUntilSizeBelowThreShold() throws IOException {
        synchronized (lock) {
            long total = 0;
            for (Segment segment : segments.values()) {
                total += segment.sizeInBytes();
            }

            while (total > maxBytes) {
                Segment oldest = segments.firstEntry().getValue();
                if (oldest == activeSegment) {
                    break;
                }
                total -= oldest.sizeInBytes();
                segments.pollFirstEntry();
                oldest.delete();
            }
        }
    }


    public long earliestOffset() {
        synchronized (lock) {
            return segments.firstKey();
        }
    }

    public long latestOffset() throws IOException {
        synchronized (lock) {
            return activeSegment.getNextOffset();
        }
    }
}
