package dev.skystream.api.web;

import dev.skystream.api.service.InvalidRequestException;
import dev.skystream.api.service.NotFoundException;
import java.net.URI;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Every error leaves the API as a Problem Details document (RFC 9457,
 * application/problem+json). The base class already does this for Spring's own errors such as a
 * missing parameter or an unknown URL; the methods below add ours.
 */
@RestControllerAdvice
public class ProblemExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ProblemExceptionHandler.class);
    private static final String TYPE_BASE = "https://skystream.dev/problems/";

    @ExceptionHandler(InvalidRequestException.class)
    ProblemDetail invalid(InvalidRequestException e) {
        return problem(HttpStatus.BAD_REQUEST, "invalid-request", "Invalid request", e.getMessage());
    }

    @ExceptionHandler(NotFoundException.class)
    ProblemDetail notFound(NotFoundException e) {
        return problem(HttpStatus.NOT_FOUND, "not-found", "Not found", e.getMessage());
    }

    /** Redis or the database is unreachable or failed: say so, without leaking details. */
    @ExceptionHandler(DataAccessException.class)
    ProblemDetail dependency(DataAccessException e) {
        log.error("data access failed", e);
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "dependency-unavailable",
                "Dependency unavailable", "A data store is not available right now; try again shortly.");
    }

    private static ProblemDetail problem(HttpStatus status, String type, String title, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setType(URI.create(TYPE_BASE + type));
        problem.setTitle(title);
        return problem;
    }
}
