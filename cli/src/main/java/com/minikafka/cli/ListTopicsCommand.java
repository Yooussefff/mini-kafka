package com.minikafka.cli;

import com.minikafka.client.admin.AdminClient;
import com.minikafka.client.admin.TopicInfo;
import picocli.CommandLine.Command;
import picocli.CommandLine.ParentCommand;

import java.util.concurrent.Callable;

@Command(name = "list", mixinStandardHelpOptions = true, description = "List topics")
public class ListTopicsCommand implements Callable<Integer> {

    @ParentCommand
    TopicsCommand topics;

    @Override
    public Integer call() throws Exception {
        try (AdminClient admin = new AdminClient(topics.cli.host(), topics.cli.port())) {
            for (TopicInfo topic : admin.listTopics()) {
                System.out.println(topic.name() + "  " + topic.partitionCount());
            }
        }
        return 0;
    }
}
