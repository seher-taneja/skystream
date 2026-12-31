package dev.skystream.api.live;

import dev.skystream.api.model.Alert;
import dev.skystream.api.model.Position;
import dev.skystream.api.service.InvalidRequestException;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Connects the Kafka side to the browser side. Plain Java: who calls {@link #tick} and on which
 * threads the flushes run is decided outside (LiveConfig), so tests can decide it themselves.
 */
final class LiveHub {

    private static final Logger LOG = LoggerFactory.getLogger(LiveHub.class);
    private static final Duration MAX_PING = Duration.ofSeconds(60);

    private final Set<LiveClient> clients = ConcurrentHashMap.newKeySet();
    private final AlertFilter alertFilter = new AlertFilter();
    private final LiveMap map;
    private final SnapshotSource snapshots;
    private final LiveMetrics metrics;
    private final Clock clock;
    private final Executor executor;
    private final LiveProperties props;
    private final double maxBoxDegrees;

    LiveHub(LiveMap map, SnapshotSource snapshots, LiveMetrics metrics, Clock clock,
            Executor executor, LiveProperties props, double maxBoxDegrees) {
        this.map = map;
        this.snapshots = snapshots;
        this.metrics = metrics;
        this.clock = clock;
        this.executor = executor;
        this.props = props;
        this.maxBoxDegrees = maxBoxDegrees;
        metrics.watch(clients, map);
    }

    // ---- from Kafka -------------------------------------------------------------------------

    void onPosition(Position position) {
        map.update(position);
    }

    void onAlert(Alert alert) {
        if (!alertFilter.isNew(alert)) {
            return;
        }
        for (LiveClient client : clients) {
            if (!client.offer(alert)) {
                // Never lose an alert silently: the browser reconnects and reads /api/v1/alerts.
                disconnect(client, ClientSender.CloseReason.ALERTS_OVERFLOW);
            }
        }
    }

    // ---- from the browsers ------------------------------------------------------------------

    LiveClient connect(ClientSender sender) {
        LiveClient client =
                new LiveClient(sender, map, snapshots, metrics, clock, props.alertQueueSize());
        clients.add(client);
        return client;
    }

    void onMessage(LiveClient client, String text) {
        try {
            switch (Protocol.parse(text, maxBoxDegrees)) {
                case Protocol.Viewport v -> client.look(v.box());
                case Protocol.Pong p -> {
                    Duration trip = Duration.between(p.serverTime(), clock.instant());
                    if (!trip.isNegative() && trip.compareTo(MAX_PING) <= 0) { // else not a real pong
                        metrics.ping(trip);
                        client.roundTrip(trip);
                    }
                }
                case Protocol.Delays d -> d.delays().forEach(metrics::browserDelay);
            }
        } catch (InvalidRequestException e) {
            client.errorSoon(e.getMessage());
        }
    }

    /** The connection is gone (closed by either side). */
    void onClosed(LiveClient client) {
        client.markClosed();
        clients.remove(client);
    }

    // ---- from the scheduler -----------------------------------------------------------------

    /** Starts one flush for every browser that needs one and is not still busy with the last. */
    void tick() {
        for (LiveClient client : clients) {
            if (!client.hasWork()) {
                continue;
            }
            if (client.tryStart()) {
                executor.execute(() -> flush(client));
            } else if (!client.isClosed()) {
                metrics.skippedTick();
                if (client.sendingForMs() > props.sendTimeLimitMs()) {
                    disconnect(client, ClientSender.CloseReason.TOO_SLOW);
                }
            }
        }
    }

    void pingAll() {
        clients.forEach(LiveClient::pingSoon);
    }

    void expire() {
        map.expire();
    }

    private void flush(LiveClient client) {
        try {
            client.flush();
        } catch (IOException | RuntimeException e) {
            if (!client.isClosed()) { // a browser that just left is normal, not worth a line
                LOG.warn("sending to a browser failed, closing it: {}", e.toString());
            }
            disconnect(client, ClientSender.CloseReason.SEND_FAILED);
        }
    }

    private void disconnect(LiveClient client, ClientSender.CloseReason reason) {
        clients.remove(client);
        if (client.markClosed()) {
            metrics.disconnected(reason);
            // Closing can wait for the network, so never on a Kafka or scheduler thread.
            executor.execute(() -> client.closeConnection(reason));
        }
    }
}
