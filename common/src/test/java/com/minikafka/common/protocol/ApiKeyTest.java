package com.minikafka.common.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApiKeyTest {

    @Test
    void codesArePartOfTheWireProtocolAndMustNeverChange() {
        assertThat(ApiKey.PRODUCE.getCode()).isEqualTo((short) 0);
        assertThat(ApiKey.FETCH.getCode()).isEqualTo((short) 1);
        assertThat(ApiKey.LIST_OFFSETS.getCode()).isEqualTo((short) 2);
        assertThat(ApiKey.METADATA.getCode()).isEqualTo((short) 3);
        assertThat(ApiKey.CREATE_TOPIC.getCode()).isEqualTo((short) 19);
    }

    @Test
    void fromCodeReturnsMatchingKey() {
        for (ApiKey key : ApiKey.values()) {
            assertThat(ApiKey.fromCode(key.getCode())).isEqualTo(key);
        }
    }

    @Test
    void fromCodeThrowsOnUnknownCode() {
        assertThatThrownBy(() -> ApiKey.fromCode((short) 99))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("99");
    }
}