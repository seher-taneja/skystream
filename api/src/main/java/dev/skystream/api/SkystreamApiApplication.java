package dev.skystream.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Entry point of the SkyStream REST API. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class SkystreamApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(SkystreamApiApplication.class, args);
    }
}
