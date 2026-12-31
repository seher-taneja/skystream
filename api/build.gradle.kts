// SkyStream API: Java 25, Spring Boot 4.2.1 (versions in docs/versions.md).
plugins {
    java
    id("org.springframework.boot") version "4.2.1"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "dev.skystream"
version = "0.1.0"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

// docs/versions.md pins these; the Spring Boot BOM would otherwise choose its own.
extra["junit-jupiter.version"] = "6.1.3"
extra["assertj.version"] = "3.27.7"
extra["testcontainers.version"] = "2.0.5"

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-data-redis")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-websocket")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("io.micrometer:micrometer-registry-prometheus")
    // springdoc 3.3.x is the line built for Spring Boot 4.2 (see docs/versions.md).
    implementation("org.springdoc:springdoc-openapi-starter-webmvc-ui:3.3.1")
    runtimeOnly("org.postgresql:postgresql")

    // spring-test (MockMvc), @SpringBootTest; the tests use Testcontainers' core module only.
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    // A real Kafka broker inside the test JVM (@EmbeddedKafka), for the live-updates test.
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    // CI logs are the only place a failure can be read: print the reason, not just the name.
    testLogging {
        events("failed", "skipped")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
