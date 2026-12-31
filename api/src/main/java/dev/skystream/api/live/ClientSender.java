package dev.skystream.api.live;

import java.io.IOException;

/** The way out to one browser. An interface, so the live logic can be tested without a network. */
interface ClientSender {

    /** Sends one message; may block while the browser is slow to take it. */
    void send(String json) throws IOException;

    /** How long the message being sent right now has been in progress; 0 when none is. */
    long sendingForMs();

    void close(CloseReason reason);

    enum CloseReason { ALERTS_OVERFLOW, TOO_SLOW, SEND_FAILED }
}
