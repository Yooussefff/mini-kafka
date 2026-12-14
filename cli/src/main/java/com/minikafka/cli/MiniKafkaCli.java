package com.minikafka.cli;

import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

@Command(name = "mini-kafka", mixinStandardHelpOptions = true,
        description = "Command-line tools for Mini Kafka",
        subcommands = {TopicsCommand.class, ConsoleProducerCommand.class, ConsoleConsumerCommand.class})
public class MiniKafkaCli {

    @Option(names = "--bootstrap-server", defaultValue = "localhost:9092",
            description = "Broker address as host:port (default: ${DEFAULT-VALUE})")
    String bootstrapServer;

    public static void main(String[] args) {
        CommandLine commandLine = new CommandLine(new MiniKafkaCli())
                .setExecutionExceptionHandler((e, cmd, parseResult) -> {
                    cmd.getErr().println("Error: " + errorMessage(e));
                    return 1;
                });
        int exitCode = commandLine.execute(args);
        System.exit(exitCode == 0 ? 0 : 1);
    }

    String host() {
        return bootstrapServer.substring(0, separatorIndex());
    }

    int port() {
        return Integer.parseInt(bootstrapServer.substring(separatorIndex() + 1));
    }

    static String errorMessage(Throwable e) {
        Throwable cause = e;
        if ((e instanceof CompletionException || e instanceof ExecutionException) && e.getCause() != null) {
            cause = e.getCause();
        }
        return cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
    }

    private int separatorIndex() {
        int index = bootstrapServer.lastIndexOf(':');
        if (index <= 0) {
            throw new IllegalArgumentException("--bootstrap-server must be host:port, got " + bootstrapServer);
        }
        return index;
    }
}
