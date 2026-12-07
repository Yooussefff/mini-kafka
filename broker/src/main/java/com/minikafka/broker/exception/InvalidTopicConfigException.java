package com.minikafka.broker.exception;

public class InvalidTopicConfigException extends RuntimeException {
    public InvalidTopicConfigException(String message) {
        super(message);
    }
}
