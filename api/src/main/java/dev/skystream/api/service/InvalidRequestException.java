package dev.skystream.api.service;

/** The client sent something we refuse (bad format, too large). Becomes HTTP 400. */
public class InvalidRequestException extends RuntimeException {

    public InvalidRequestException(String message) {
        super(message);
    }
}
