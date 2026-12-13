package com.minikafka.broker.topic;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

public class Partitioner {

    private final AtomicInteger counter = new AtomicInteger();

    public int partition(Integer requested, byte[] key, int partitionCount) {
        if (requested != null) {
            return requested;
        }
        if (key != null) {
            return Math.floorMod(Arrays.hashCode(key), partitionCount);
        }
        return Math.floorMod(counter.getAndIncrement(), partitionCount);
    }
}