package com.minikafka.broker.topic;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionerTest {

    private final Partitioner partitioner = new Partitioner();

    @Test
    void requestedPartitionIsReturnedAsIs() {
        assertThat(partitioner.partition(2, "key".getBytes(), 3)).isEqualTo(2);
    }

    @Test
    void sameKeyAlwaysGoesToSamePartition() {
        int first = partitioner.partition(null, "customer-7".getBytes(), 3);

        for (int i = 0; i < 100; i++) {
            assertThat(partitioner.partition(null, "customer-7".getBytes(), 3)).isEqualTo(first);
        }
    }

    @Test
    void keyedPartitionIsAlwaysInRange() {
        for (int i = 0; i < 1000; i++) {
            int partition = partitioner.partition(null, ("key-" + i).getBytes(), 3);
            assertThat(partition).isBetween(0, 2);
        }
    }

    @Test
    void differentKeysSpreadAcrossPartitions() {
        Set<Integer> used = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            used.add(partitioner.partition(null, ("key-" + i).getBytes(), 3));
        }
        assertThat(used).containsExactlyInAnyOrder(0, 1, 2);
    }

    @Test
    void withoutKeyUsesRoundRobin() {
        List<Integer> partitions = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            partitions.add(partitioner.partition(null, null, 3));
        }
        assertThat(partitions).containsExactly(0, 1, 2, 0, 1, 2);
    }
}