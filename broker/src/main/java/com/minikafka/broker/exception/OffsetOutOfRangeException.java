package com.minikafka.broker.exception;

public class OffsetOutOfRangeException extends RuntimeException {

    public OffsetOutOfRangeException(long offset, long start, long end) {
        super("Offset " + offset + " is out of range [" + start + ", " + end + "]");
    }

}
