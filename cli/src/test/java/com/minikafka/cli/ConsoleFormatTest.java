package com.minikafka.cli;

import com.minikafka.client.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class ConsoleFormatTest {

    @Test
    void splitWithoutSeparatorUsesWholeLineAsValue() {
        ConsoleFormat.KeyValue keyValue = ConsoleFormat.split("customer-7:order", null);

        assertThat(keyValue.key()).isNull();
        assertThat(keyValue.value()).isEqualTo("customer-7:order");
    }

    @Test
    void splitOnFirstSeparator() {
        ConsoleFormat.KeyValue keyValue = ConsoleFormat.split("customer-7:order:42", ":");

        assertThat(keyValue.key()).isEqualTo("customer-7");
        assertThat(keyValue.value()).isEqualTo("order:42");
    }

    @Test
    void splitWhenSeparatorIsMissingInLineUsesNullKey() {
        ConsoleFormat.KeyValue keyValue = ConsoleFormat.split("no separator here", ":");

        assertThat(keyValue.key()).isNull();
        assertThat(keyValue.value()).isEqualTo("no separator here");
    }

    @Test
    void splitWithSeparatorAtTheStartGivesEmptyKey() {
        ConsoleFormat.KeyValue keyValue = ConsoleFormat.split(":value", ":");

        assertThat(keyValue.key()).isEmpty();
        assertThat(keyValue.value()).isEqualTo("value");
    }

    @Test
    void splitWithMultiCharacterSeparator() {
        ConsoleFormat.KeyValue keyValue = ConsoleFormat.split("k=>v", "=>");

        assertThat(keyValue.key()).isEqualTo("k");
        assertThat(keyValue.value()).isEqualTo("v");
    }

    @Test
    void formatPrintsOnlyValueByDefault() {
        ConsumerRecord record = new ConsumerRecord("orders", 0, 5L, 1L, "k".getBytes(), "hello".getBytes());

        assertThat(ConsoleFormat.format(record, false)).isEqualTo("hello");
    }

    @Test
    void formatPrintsKeyTabValueWithPrintKey() {
        ConsumerRecord record = new ConsumerRecord("orders", 0, 5L, 1L, "k".getBytes(), "hello".getBytes());

        assertThat(ConsoleFormat.format(record, true)).isEqualTo("k\thello");
    }

    @Test
    void formatPrintsNullForMissingKey() {
        ConsumerRecord record = new ConsumerRecord("orders", 0, 5L, 1L, null, "hello".getBytes());

        assertThat(ConsoleFormat.format(record, true)).isEqualTo("null\thello");
    }

    @Test
    void formatDecodesUtf8() {
        ConsumerRecord record = new ConsumerRecord("orders", 0, 5L, 1L, null, "مرحبا".getBytes(StandardCharsets.UTF_8));

        assertThat(ConsoleFormat.format(record, false)).isEqualTo("مرحبا");
    }
}
