package dev.skystream.api.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class GeoBoxTest {

    @Test
    void parses_four_numbers() {
        GeoBox box = GeoBox.parse("-98.5,29.5,-96.5,31.0", 10);
        assertThat(box.minLon()).isEqualTo(-98.5);
        assertThat(box.minLat()).isEqualTo(29.5);
        assertThat(box.maxLon()).isEqualTo(-96.5);
        assertThat(box.maxLat()).isEqualTo(31.0);
        assertThat(box.contains(30.0, -97.0)).isTrue();
        assertThat(box.contains(32.0, -97.0)).isFalse();
    }

    @Test
    void refuses_the_wrong_number_of_values() {
        assertThatThrownBy(() -> GeoBox.parse("1,2,3", 10))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("four numbers");
        assertThatThrownBy(() -> GeoBox.parse("", 10)).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> GeoBox.parse(null, 10)).isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void refuses_text_and_non_finite_numbers() {
        assertThatThrownBy(() -> GeoBox.parse("a,2,3,4", 10))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("not a number");
        assertThatThrownBy(() -> GeoBox.parse("NaN,2,3,4", 10))
                .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> GeoBox.parse("Infinity,2,3,4", 10))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void refuses_corners_in_the_wrong_order_and_empty_boxes() {
        assertThatThrownBy(() -> GeoBox.parse("-96,29,-98,31", 10))
                .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> GeoBox.parse("-98,31,-96,29", 10))
                .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> GeoBox.parse("-98,29,-98,31", 10))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void refuses_coordinates_outside_the_world() {
        assertThatThrownBy(() -> GeoBox.parse("-98,29,-96,91", 10))
                .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> GeoBox.parse("-181,29,-96,31", 10))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void refuses_a_box_larger_than_the_limit_but_accepts_exactly_the_limit() {
        assertThat(GeoBox.parse("-100,25,-90,35", 10)).isNotNull();
        assertThatThrownBy(() -> GeoBox.parse("-100,25,-89.9,35", 10))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("at most 10.0 degrees");
        assertThatThrownBy(() -> GeoBox.parse("-100,25,-90,35.1", 10))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void measures_its_size_in_kilometres() {
        GeoBox box = GeoBox.parse("0,0,1,1", 10);
        assertThat(box.heightKm()).isBetween(110.0, 111.5);
        assertThat(box.widthKm()).isBetween(110.0, 111.5);
        GeoBox north = GeoBox.parse("0,60,1,61", 10);
        assertThat(north.widthKm()).isBetween(53.0, 57.0); // narrower toward the pole
    }
}
