package com.minikafka.broker.network;

import com.minikafka.broker.exception.InvalidTopicConfigException;
import com.minikafka.broker.exception.InvalidTopicNameException;
import com.minikafka.broker.exception.OffsetOutOfRangeException;
import com.minikafka.broker.exception.PartitionNotFoundException;
import com.minikafka.broker.exception.TopicAlreadyExistsException;
import com.minikafka.broker.exception.TopicNotFoundException;
import com.minikafka.broker.message.Message;
import com.minikafka.broker.storage.SegmentedLog;
import com.minikafka.broker.topic.AppendResult;
import com.minikafka.broker.topic.Topic;
import com.minikafka.broker.topic.TopicConfig;
import com.minikafka.broker.topic.TopicManager;
import com.minikafka.common.protocol.ErrorCode;
import com.minikafka.common.protocol.InvalidPayloadException;
import com.minikafka.common.protocol.RequestFrame;
import com.minikafka.common.protocol.ResponseFrame;
import com.minikafka.common.protocol.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

@Component
public class RequestDispatcher {

    private static final Logger log = LoggerFactory.getLogger(RequestDispatcher.class);
    private static final short SUPPORTED_VERSION = 0;

    private final TopicManager topicManager;

    public RequestDispatcher(TopicManager topicManager) {
        this.topicManager = topicManager;
    }

    public ResponseFrame dispatch(RequestFrame request) {
        if (request.apiVersion() != SUPPORTED_VERSION) {
            return error(request, ErrorCode.UNSUPPORTED_VERSION);
        }
        try {
            byte[] payload = switch (request.apiKey()) {
                case CREATE_TOPIC -> createTopic(CreateTopicRequest.fromBytes(request.payload()));
                case METADATA -> metadata(MetadataRequest.fromBytes(request.payload()));
                case LIST_OFFSETS -> listOffsets(ListOffsetsRequest.fromBytes(request.payload()));
                case PRODUCE -> produce(ProduceRequest.fromBytes(request.payload()));
                case FETCH -> fetch(FetchRequest.fromBytes(request.payload()));
                default -> throw new UnsupportedOperationException("Not implemented yet: " + request.apiKey());
            };
            return new ResponseFrame(request.correlationId(), ErrorCode.NONE, payload);
        } catch (Exception e) {
            return error(request, errorCodeFor(e));
        }
    }

    private byte[] createTopic(CreateTopicRequest request) throws IOException {
        TopicConfig config = new TopicConfig(
                orNull(request.retentionMs()),
                orNull(request.retentionBytes()),
                request.numPartitions() == -1 ? null : request.numPartitions());
        topicManager.createTopic(request.topic(), config);
        return new CreateTopicResponse().toBytes();
    }

    private byte[] metadata(MetadataRequest request) {
        Collection<String> names = request.topics().isEmpty()
                ? topicManager.listTopics()
                : request.topics();

        List<TopicMetadata> topics = names.stream()
                .sorted()
                .map(this::describeTopic)
                .toList();

        return new MetadataResponse(topics).toBytes();
    }

    private TopicMetadata describeTopic(String name) {
        try {
            int partitions = topicManager.getTopic(name).getPartitionCount();
            return new TopicMetadata(name, ErrorCode.NONE, partitions);
        } catch (TopicNotFoundException e) {
            return new TopicMetadata(name, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0);
        }
    }

    private byte[] listOffsets(ListOffsetsRequest request) throws IOException {
        SegmentedLog log = topicManager.getTopic(request.topic()).getPartition(request.partition());
        return new ListOffsetsResponse(log.earliestOffset(), log.latestOffset()).toBytes();
    }

    private byte[] produce(ProduceRequest request) throws IOException {
        Topic topic = topicManager.getTopic(request.topic());

        for (ProduceRecord record : request.records()) {
            validate(topic, record);
        }

        List<ProduceResult> results = new ArrayList<>();
        for (ProduceRecord record : request.records()) {
            Integer partition = record.partition() == -1 ? null : record.partition();
            AppendResult result = topic.append(partition, record.key(), record.value());
            results.add(new ProduceResult(result.partition(), result.offset()));
        }
        return new ProduceResponse(results).toBytes();
    }

    private byte[] fetch(FetchRequest request) throws IOException {
        if (request.maxMessages() <= 0) {
            throw new InvalidPayloadException("maxMessages must be greater than 0");
        }
        SegmentedLog log = topicManager.getTopic(request.topic()).getPartition(request.partition());
        if (request.offset() == log.latestOffset()) {
            return new FetchResponse(List.of()).toBytes();
        }

        List<FetchedRecord> records = new ArrayList<>();
        for (Message message : log.read(request.offset(), request.maxMessages())) {
            records.add(new FetchedRecord(message.offset(), message.timestamp().toEpochMilli(), message.key(), message.value()));
        }
        return new FetchResponse(records).toBytes();
    }

    private static void validate(Topic topic, ProduceRecord record) {
        if (record.value() == null) {
            throw new InvalidPayloadException("value is required");
        }
        if (record.partition() != -1) {
            topic.getPartition(record.partition());
        }
    }

    private static Long orNull(long value) {
        return value == -1 ? null : value;
    }

    private ErrorCode errorCodeFor(Exception e) {
        return switch (e) {
            case TopicAlreadyExistsException _ -> ErrorCode.TOPIC_ALREADY_EXISTS;
            case InvalidTopicNameException _ -> ErrorCode.INVALID_TOPIC;
            case TopicNotFoundException _, PartitionNotFoundException _ -> ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
            case OffsetOutOfRangeException _ -> ErrorCode.OFFSET_OUT_OF_RANGE;
            case InvalidTopicConfigException _, InvalidPayloadException _, UnsupportedOperationException _ ->
                    ErrorCode.INVALID_REQUEST;
            default -> {
                log.error("Unexpected error while handling request", e);
                yield ErrorCode.UNKNOWN_SERVER_ERROR;
            }
        };
    }

    private static ResponseFrame error(RequestFrame request, ErrorCode code) {
        return new ResponseFrame(request.correlationId(), code, null);
    }
}