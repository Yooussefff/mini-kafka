package com.minikafka.common.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ErrorCodeTest {

    @Test
    void codesArePartOfTheWireProtocolAndMustNeverChange() {
        assertThat(ErrorCode.NONE.getCode()).isEqualTo((short) 0);
        assertThat(ErrorCode.UNKNOWN_SERVER_ERROR.getCode()).isEqualTo((short) -1);
        assertThat(ErrorCode.OFFSET_OUT_OF_RANGE.getCode()).isEqualTo((short) 1);
        assertThat(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.getCode()).isEqualTo((short) 3);
        assertThat(ErrorCode.INVALID_TOPIC.getCode()).isEqualTo((short) 17);
        assertThat(ErrorCode.UNSUPPORTED_VERSION.getCode()).isEqualTo((short) 35);
        assertThat(ErrorCode.TOPIC_ALREADY_EXISTS.getCode()).isEqualTo((short) 36);
        assertThat(ErrorCode.INVALID_REQUEST.getCode()).isEqualTo((short) 42);
    }

    @Test
    void fromCodeReturnsMatchingErrorCode() {
        for (ErrorCode errorCode : ErrorCode.values()) {
            assertThat(ErrorCode.fromCode(errorCode.getCode())).isEqualTo(errorCode);
        }
    }

    @Test
    void fromCodeThrowsOnUnknownCode() {
        assertThatThrownBy(() -> ErrorCode.fromCode((short) 99))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("99");
    }
}