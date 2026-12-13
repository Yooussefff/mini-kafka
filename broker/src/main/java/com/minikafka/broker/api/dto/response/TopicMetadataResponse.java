package com.minikafka.broker.api.dto.response;

import java.util.List;

public record TopicMetadataResponse(String name, List<PartitionMetadata> partitions) {
}
