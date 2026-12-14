package com.minikafka.cli;

import com.minikafka.client.admin.AdminClient;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.util.concurrent.Callable;

@Command(name = "create", mixinStandardHelpOptions = true, description = "Create a topic")
public class CreateTopicCommand implements Callable<Integer> {

    @ParentCommand
    TopicsCommand topics;

    @Option(names = "--name", required = true, description = "Topic name")
    String name;

    @Option(names = "--partitions", defaultValue = "-1", description = "Number of partitions (-1 = broker default)")
    int partitions;

    @Option(names = "--retention-ms", defaultValue = "-1", description = "Retention time in ms (-1 = broker default)")
    long retentionMs;

    @Option(names = "--retention-bytes", defaultValue = "-1", description = "Retention size in bytes (-1 = broker default)")
    long retentionBytes;

    @Override
    public Integer call() throws Exception {
        try (AdminClient admin = new AdminClient(topics.cli.host(), topics.cli.port())) {
            admin.createTopic(name, partitions, retentionMs, retentionBytes);
        }
        System.out.println("Created topic " + name);
        return 0;
    }
}
