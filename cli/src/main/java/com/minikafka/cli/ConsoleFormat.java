package com.minikafka.cli;

import com.minikafka.client.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;

public final class ConsoleFormat {

    public static KeyValue split(String line, String separator) {
        if (separator == null) {
            return new KeyValue(null, line);
        }
        int index = line.indexOf(separator);
        if (index == -1) {
            return new KeyValue(null, line);
        }
        return new KeyValue(line.substring(0, index), line.substring(index + separator.length()));
    }

    public static String format(ConsumerRecord record, boolean printKey) {
        String value = text(record.value());
        if (!printKey) {
            return value;
        }
        return text(record.key()) + "\t" + value;
    }

    private static String text(byte[] bytes) {
        return bytes == null ? "null" : new String(bytes, StandardCharsets.UTF_8);
    }

    public record KeyValue(String key, String value) {}
}
