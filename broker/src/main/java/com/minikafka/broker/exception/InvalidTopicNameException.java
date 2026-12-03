package com.minikafka.broker.exception;

public class InvalidTopicNameException extends RuntimeException {
    public InvalidTopicNameException(String topic) {
        super("Invalid topic name: " + topic);
    }
}
