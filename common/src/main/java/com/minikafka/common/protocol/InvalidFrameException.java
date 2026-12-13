package com.minikafka.common.protocol;

public class InvalidFrameException extends RuntimeException {

    public InvalidFrameException(int size) {
        super("Invalid frame size: " + size);
    }
}