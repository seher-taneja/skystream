package dev.skystream;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PingTest {
    @Test
    void pingReturnsPong() {
        assertThat(Ping.ping()).isEqualTo("pong");
    }
}
