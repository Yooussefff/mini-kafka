package com.minikafka.cli;

import picocli.CommandLine.Command;
import picocli.CommandLine.ParentCommand;

@Command(name = "topics", mixinStandardHelpOptions = true,
        description = "Create and list topics",
        subcommands = {CreateTopicCommand.class, ListTopicsCommand.class})
public class TopicsCommand {

    @ParentCommand
    MiniKafkaCli cli;
}
