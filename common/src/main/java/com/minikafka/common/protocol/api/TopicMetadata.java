package com.minikafka.common.protocol.api;

import com.minikafka.common.protocol.ErrorCode;

public record TopicMetadata(String name, ErrorCode errorCode, int partitionCount) {}
