package com.minikafka.broker.exception;

public class CorruptMessageException extends RuntimeException {
    public CorruptMessageException() {
        super("Corrupt Message");
    }
}
