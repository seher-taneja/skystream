package dev.skystream.api.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.skystream.api.config.ApiProperties;
import dev.skystream.api.service.InputRules.AlertFilter;
import org.junit.jupiter.api.Test;

class InputRulesTest {

    private final InputRules rules = new InputRules(new ApiProperties(10.0, 5000, 30, 120, 5000, 200, 50));

    @Test
    void icao24_is_lower_cased_and_must_be_six_hex_characters() {
        assertThat(rules.icao24("A1B2C3")).isEqualTo("a1b2c3");
        assertThat(rules.icao24(" a1b2c3 ")).isEqualTo("a1b2c3");
        for (String bad : new String[] {"a1b2c", "a1b2c3d", "g1b2c3", "", null, "a1b2c3; drop"}) {
            assertThatThrownBy(() -> rules.icao24(bad)).isInstanceOf(InvalidRequestException.class);
        }
    }

    @Test
    void callsign_is_upper_cased_and_must_be_two_to_eight_letters_or_digits() {
        assertThat(rules.callsign("ual123")).isEqualTo("UAL123");
        for (String bad : new String[] {"U", "UAL123456", "UAL 12", "UAL-12", "", null}) {
            assertThatThrownBy(() -> rules.callsign(bad)).isInstanceOf(InvalidRequestException.class);
        }
    }

    @Test
    void airport_is_an_ident_such_as_kaus() {
        assertThat(rules.airport("kaus")).isEqualTo("KAUS");
        assertThat(rules.airport("US-0001")).isEqualTo("US-0001");
        for (String bad : new String[] {"K", "TOOLONGIDENT", "KA US", "", null, "KA'US"}) {
            assertThatThrownBy(() -> rules.airport(bad)).isInstanceOf(InvalidRequestException.class);
        }
    }

    @Test
    void minutes_defaults_to_30_and_stays_within_1_to_120() {
        assertThat(rules.minutes(null)).isEqualTo(30);
        assertThat(rules.minutes("")).isEqualTo(30);
        assertThat(rules.minutes("1")).isEqualTo(1);
        assertThat(rules.minutes("120")).isEqualTo(120);
        for (String bad : new String[] {"0", "-5", "121", "abc", "1.5", "99999999999"}) {
            assertThatThrownBy(() -> rules.minutes(bad)).isInstanceOf(InvalidRequestException.class);
        }
    }

    @Test
    void alert_status_is_open_closed_or_all_and_defaults_to_open() {
        assertThat(rules.alertStatus(null)).isEqualTo(AlertFilter.OPEN);
        assertThat(rules.alertStatus("OPEN")).isEqualTo(AlertFilter.OPEN);
        assertThat(rules.alertStatus("closed")).isEqualTo(AlertFilter.CLOSED);
        assertThat(rules.alertStatus("all")).isEqualTo(AlertFilter.ALL);
        assertThatThrownBy(() -> rules.alertStatus("updated"))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void the_box_limit_comes_from_the_settings() {
        InputRules small = new InputRules(new ApiProperties(2.0, 5000, 30, 120, 5000, 200, 50));
        assertThat(small.box("0,0,2,2")).isNotNull();
        assertThatThrownBy(() -> small.box("0,0,2.5,2"))
                .isInstanceOf(InvalidRequestException.class);
    }
}
