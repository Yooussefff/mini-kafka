package com.minikafka.cli;

import com.minikafka.client.producer.Producer;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

@Command(name = "console-producer", mixinStandardHelpOptions = true,
        description = "Send each line from stdin as a record")
public class ConsoleProducerCommand implements Callable<Integer> {

    @ParentCommand
    MiniKafkaCli cli;

    @Option(names = "--topic", required = true, description = "Topic to send to")
    String topic;

    @Option(names = "--key-separator", description = "Split each line into key and value on the first separator")
    String keySeparator;

    @Override
    public Integer call() throws Exception {
        AtomicBoolean failed = new AtomicBoolean();
        try (Producer producer = new Producer(cli.host(), cli.port());
             BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                ConsoleFormat.KeyValue keyValue = ConsoleFormat.split(line, keySeparator);
                byte[] key = keyValue.key() == null ? null : keyValue.key().getBytes(StandardCharsets.UTF_8);
                byte[] value = keyValue.value().getBytes(StandardCharsets.UTF_8);
                producer.send(topic, key, value).whenComplete((metadata, error) -> {
                    if (error != null && !failed.getAndSet(true)) {
                        System.err.println("Error: " + MiniKafkaCli.errorMessage(error));
                    }
                });
            }
            producer.flush();
        }
        return failed.get() ? 1 : 0;
    }
}
