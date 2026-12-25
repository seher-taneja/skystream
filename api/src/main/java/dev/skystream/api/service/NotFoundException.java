package dev.skystream.api.service;

/** The thing asked for does not exist (or is no longer live). Becomes HTTP 404. */
public class NotFoundException extends RuntimeException {

    public NotFoundException(String message) {
        super(message);
    }
}
