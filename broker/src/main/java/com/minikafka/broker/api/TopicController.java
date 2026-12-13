package com.minikafka.broker.api;

import com.minikafka.broker.api.dto.request.CreateTopicRequest;
import com.minikafka.broker.api.dto.response.PartitionMetadata;
import com.minikafka.broker.api.dto.response.TopicMetadataResponse;
import com.minikafka.broker.storage.SegmentedLog;
import com.minikafka.broker.topic.Topic;
import com.minikafka.broker.topic.TopicManager;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@RestController
@RequestMapping("/api")
public class TopicController {

    private final TopicManager topicManager;

    public TopicController(TopicManager topicManager) {
        this.topicManager = topicManager;
    }

    @PostMapping("/topics")
    @ResponseStatus(HttpStatus.CREATED)
    public void createTopic(@RequestBody CreateTopicRequest request) throws IOException {
        topicManager.createTopic(request.name(), request.topicConfig());
    }

    @GetMapping("/topics")
    public Set<String> listTopics() {
        return topicManager.listTopics();
    }

    @GetMapping("/topics/{topic}")
    public TopicMetadataResponse describeTopic(@PathVariable String topic) throws IOException {
        Topic t =  topicManager.getTopic(topic);
        List<PartitionMetadata>partitions = new ArrayList<>();

        for (int i = 0; i < t.getPartitionCount(); i++) {
            SegmentedLog log = t.getPartition(i);
            partitions.add(new PartitionMetadata(i, log.earliestOffset(), log.latestOffset()));
        }

        return new TopicMetadataResponse(topic, partitions);
    }
}