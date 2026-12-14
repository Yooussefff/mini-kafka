# Mini Kafka

A small Kafka built from scratch in Java, for learning.

## CLI

Build the runnable jar:

```bash
./mvnw -pl cli -am package
```

Every command takes `--bootstrap-server host:port` (default `localhost:9092`) before the subcommand.

Create a topic:

```bash
java -jar cli/target/mini-kafka-cli.jar topics create --name orders --partitions 3
```

List topics (prints `name  partitions` per line):

```bash
java -jar cli/target/mini-kafka-cli.jar topics list
```

Send each line of stdin as a record, splitting `key:value` on the first `:`:

```bash
java -jar cli/target/mini-kafka-cli.jar console-producer --topic orders --key-separator :
```

Print records from the beginning, with keys, until Ctrl+C:

```bash
java -jar cli/target/mini-kafka-cli.jar console-consumer --topic orders --from-beginning --print-key
```

Example with a different broker address:

```bash
java -jar cli/target/mini-kafka-cli.jar --bootstrap-server localhost:19092 topics list
```
