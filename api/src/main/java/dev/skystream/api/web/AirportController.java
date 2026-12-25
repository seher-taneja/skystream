package dev.skystream.api.web;

import dev.skystream.api.model.Board;
import dev.skystream.api.service.BoardService;
import io.swagger.v3.oas.annotations.Operation;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class AirportController {

    private final BoardService boards;

    public AirportController(BoardService boards) {
        this.boards = boards;
    }

    @Operation(summary = "Arrivals and departures near an airport",
            description = "icao is the airport ident, e.g. KAUS. Worked out from the last 10 minutes of positions.")
    @GetMapping("/airports/{icao}/board")
    public Board board(@PathVariable("icao") String icao) {
        return boards.board(icao);
    }
}
