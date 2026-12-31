package dev.skystream.api.live;

import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/** WS /ws/live. Only translates between Spring's WebSocket types and LiveHub. */
final class LiveSocketHandler extends TextWebSocketHandler {

    private static final Logger LOG = LoggerFactory.getLogger(LiveSocketHandler.class);
    private static final String CLIENT = "skystream.client";
    // Tomcat's own limit for one blocking send (default 20 s).
    private static final String TOMCAT_SEND_TIMEOUT =
            "org.apache.tomcat.websocket.BLOCKING_SEND_TIMEOUT";

    private final LiveHub hub;
    private final LiveProperties props;

    LiveSocketHandler(LiveHub hub, LiveProperties props) {
        this.hub = hub;
        this.props = props;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        if (session instanceof org.springframework.web.socket.adapter.NativeWebSocketSession nativeSession) {
            var tomcat = nativeSession.getNativeSession(jakarta.websocket.Session.class);
            if (tomcat != null) {
                tomcat.getUserProperties().put(TOMCAT_SEND_TIMEOUT, (long) props.sendTimeLimitMs());
            }
        }
        var safe = new ConcurrentWebSocketSessionDecorator(
                session, props.sendTimeLimitMs(), props.sendBufferBytes());
        session.getAttributes().put(CLIENT, hub.connect(new SessionSender(safe)));
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message)
            throws IOException {
        if (message.getPayloadLength() > props.maxMessageChars()) {
            session.close(CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }
        LiveClient client = client(session);
        if (client != null) {
            hub.onMessage(client, message.getPayload());
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable error) {
        LOG.debug("WebSocket transport error: {}", error.toString()); // afterConnectionClosed follows
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        LiveClient client = client(session);
        if (client != null) {
            hub.onClosed(client);
        }
    }

    private static LiveClient client(WebSocketSession session) {
        return (LiveClient) session.getAttributes().get(CLIENT);
    }

    private record SessionSender(ConcurrentWebSocketSessionDecorator session)
            implements ClientSender {

        @Override
        public void send(String json) throws IOException {
            session.sendMessage(new TextMessage(json));
        }

        @Override
        public long sendingForMs() {
            return session.getTimeSinceSendStarted();
        }

        @Override
        public void close(CloseReason reason) {
            try {
                session.close(switch (reason) {
                    case ALERTS_OVERFLOW -> CloseStatus.SERVICE_OVERLOAD;   // 1013: try again later
                    case TOO_SLOW -> CloseStatus.SESSION_NOT_RELIABLE;
                    case SEND_FAILED -> CloseStatus.SERVER_ERROR;
                });
            } catch (IOException | RuntimeException e) {
                LOG.debug("closing a WebSocket failed: {}", e.toString());
            }
        }
    }
}
