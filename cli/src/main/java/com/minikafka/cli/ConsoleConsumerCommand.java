package com.minikafka.cli;

import com.minikafka.client.consumer.Consumer;
import com.minikafka.client.consumer.ConsumerConfig;
import com.minikafka.client.consumer.ConsumerRecord;
import com.minikafka.client.consumer.OffsetReset;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Command(name = "console-consumer", mixinStandardHelpOptions = true,
        description = "Print records from a topic until Ctrl+C")
public class ConsoleConsumerCommand implements Callable<Integer> {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);

    @ParentCommand
    MiniKafkaCli cli;

    @Option(names = "--topic", required = true, description = "Topic to read from")
    String topic;

    @Option(names = "--from-beginning", description = "Start from the earliest offset instead of the latest")
    boolean fromBeginning;

    @Option(names = "--print-key", description = "Print key<TAB>value")
    boolean printKey;

    @Override
    public Integer call() throws Exception {
        ConsumerConfig defaults = ConsumerConfig.defaults(cli.host(), cli.port());
        ConsumerConfig config = new ConsumerConfig(defaults.host(), defaults.port(),
                fromBeginning ? OffsetReset.EARLIEST : OffsetReset.LATEST,
                defaults.maxPollRecords(), defaults.retryBackoffMs(), defaults.requestTimeoutMs());

        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            try {
                stopped.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
        }));

        try (Consumer consumer = new Consumer(config)) {
            consumer.assign(topic);
            while (running.get()) {
                for (ConsumerRecord record : consumer.poll(POLL_TIMEOUT)) {
                    System.out.println(ConsoleFormat.format(record, printKey));
                }
            }
        } finally {
            stopped.countDown();
        }
        return 0;
    }
}
