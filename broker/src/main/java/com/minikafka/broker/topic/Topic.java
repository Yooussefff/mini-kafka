package com.minikafka.broker.topic;

import com.minikafka.broker.exception.PartitionNotFoundException;
import com.minikafka.broker.storage.SegmentedLog;

import java.io.IOException;
import java.util.List;

public class Topic {
    private final String name;
    private final List<SegmentedLog> partitions;
    private final Partitioner partitioner = new Partitioner();

    public Topic(String name, List<SegmentedLog> partitions) {
        this.name = name;
        this.partitions = List.copyOf(partitions);
    }

    public String getName() {
        return name;
    }

    public SegmentedLog getPartition(int partition) {
        if(partition < 0 || partition >= partitions.size()) {
            throw new PartitionNotFoundException(name, partition);
        }
        return partitions.get(partition);
    }

    public int getPartitionCount() {
        return partitions.size();
    }

    public void applyRetention() throws IOException {
        for (SegmentedLog partition : partitions) {
            partition.deleteSegmentsOlderThanThreShold();
            partition.deleteSegmentsUntilSizeBelowThreShold();
        }
    }

    public void close() throws IOException {
        for (SegmentedLog partition : partitions) {
            partition.close();
        }
    }

    public void flush() throws IOException {
        for (SegmentedLog partition : partitions) {
            partition.flush();
        }
    }

    public AppendResult append(Integer requestedPartition, byte[] key, byte[] value) throws IOException {
        int partition = partitioner.partition(requestedPartition, key, partitions.size());
        long offset = getPartition(partition).append(key, value);
        return new AppendResult(partition, offset);
    }
}
