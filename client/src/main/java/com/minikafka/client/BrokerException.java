package com.minikafka.client;

import com.minikafka.common.protocol.ErrorCode;

public class BrokerException extends RuntimeException {

    private final ErrorCode errorCode;

    public BrokerException(ErrorCode errorCode) {
        super("Broker returned error: " + errorCode.name());
        this.errorCode = errorCode;
    }

    public ErrorCode getErrorCode() {
        return errorCode;
    }
}
