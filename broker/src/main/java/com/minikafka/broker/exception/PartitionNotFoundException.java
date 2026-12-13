package com.minikafka.broker.exception;

public class PartitionNotFoundException extends RuntimeException {

    public PartitionNotFoundException(String topic, int partition) {
        super("Partition " + partition + " not found in topic " + topic);
    }
}