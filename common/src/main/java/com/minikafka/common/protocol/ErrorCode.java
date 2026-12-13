package com.minikafka.common.protocol;

public enum ErrorCode {
    NONE((short) 0),
    UNKNOWN_SERVER_ERROR((short) -1),
    OFFSET_OUT_OF_RANGE((short) 1),
    UNKNOWN_TOPIC_OR_PARTITION((short) 3),
    INVALID_TOPIC((short) 17),
    UNSUPPORTED_VERSION((short) 35),
    TOPIC_ALREADY_EXISTS((short) 36),
    INVALID_REQUEST((short) 42);

    private final short code;

    ErrorCode(short code) {
        this.code = code;
    }

    public short getCode() {
        return code;
    }

    public static ErrorCode fromCode(short code) {
        for (ErrorCode errorCode : ErrorCode.values()) {
            if (errorCode.code == code) {
                return errorCode;
            }
        }
        throw new IllegalArgumentException("Unknown api key: " + code);
    }
}
