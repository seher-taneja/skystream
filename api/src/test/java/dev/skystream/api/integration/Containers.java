package dev.skystream.api.integration;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Real Redis and TimescaleDB in Docker, started once for the whole test run. The images are the
 * ones in deploy/compose.yaml; the database gets the repository's own migration files, so the
 * tests run against the real schema.
 */
final class Containers {

    static final String TIMESCALE_IMAGE = "timescale/timescaledb-ha:pg18.7-ts2.32.3";
    static final String REDIS_IMAGE = "redis:8.12.2";
    static final String DB_USER = "postgres";
    static final String DB_PASSWORD = "test";
    static final String DB_NAME = "postgres";

    static final GenericContainer<?> REDIS = newRedis();
    static final GenericContainer<?> TIMESCALE = newTimescale();

    static {
        REDIS.start();
        TIMESCALE.start();
        migrate();
    }

    private Containers() {}

    /** A separate Redis, for the test that stops Redis and must not disturb the others. */
    static GenericContainer<?> newRedis() {
        return new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE))
                .withExposedPorts(6379)
                .waitingFor(Wait.forListeningPort())
                .withStartupTimeout(Duration.ofMinutes(2));
    }

    private static GenericContainer<?> newTimescale() {
        return new GenericContainer<>(DockerImageName.parse(TIMESCALE_IMAGE))
                .withEnv("POSTGRES_PASSWORD", DB_PASSWORD)
                .withExposedPorts(5432)
                .waitingFor(Wait.forListeningPort())
                .withStartupTimeout(Duration.ofMinutes(3));
    }

    static String jdbcUrl() {
        return "jdbc:postgresql://" + TIMESCALE.getHost() + ":" + TIMESCALE.getMappedPort(5432)
                + "/" + DB_NAME;
    }

    /**
     * Applies the "migrate:up" part of the first four migration files (positions, alerts, airports).
     * The fifth creates a continuous aggregate, which cannot run inside a transaction block and is
     * not used by the API.
     */
    private static void migrate() {
        Path folder = Path.of("..", "db", "migrations");
        try (var files = Files.list(folder)) {
            List<Path> sql = files.filter(p -> p.toString().endsWith(".sql"))
                    .filter(p -> !p.getFileName().toString().contains("per_minute"))
                    .sorted().toList();
            try (Connection connection = connectWithRetry()) {
                for (Path file : sql) {
                    String text = Files.readString(file);
                    int up = text.indexOf("-- migrate:up") + "-- migrate:up".length();
                    int down = text.indexOf("-- migrate:down");
                    try (Statement statement = connection.createStatement()) {
                        statement.execute(text.substring(up, down < 0 ? text.length() : down));
                    } catch (SQLException e) {
                        throw new IllegalStateException("migration failed: " + file.getFileName(), e);
                    }
                }
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("could not prepare the test database", e);
        }
    }

    /** The port opens a moment before Postgres accepts logins, so try for up to a minute. */
    private static Connection connectWithRetry() throws SQLException {
        long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        while (true) {
            try {
                return DriverManager.getConnection(jdbcUrl(), DB_USER, DB_PASSWORD);
            } catch (SQLException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }
}
