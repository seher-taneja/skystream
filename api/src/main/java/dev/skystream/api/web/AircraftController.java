package dev.skystream.api.web;

import dev.skystream.api.model.AircraftBox;
import dev.skystream.api.model.Position;
import dev.skystream.api.model.Track;
import dev.skystream.api.service.AircraftService;
import dev.skystream.api.service.TrackService;
import io.swagger.v3.oas.annotations.Operation;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class AircraftController {

    private final AircraftService aircraft;
    private final TrackService tracks;

    public AircraftController(AircraftService aircraft, TrackService tracks) {
        this.aircraft = aircraft;
        this.tracks = tracks;
    }

    @Operation(summary = "Aircraft in a box",
            description = "bbox = minLon,minLat,maxLon,maxLat. Answered from Redis (GEOSEARCH).")
    @GetMapping("/aircraft")
    public AircraftBox inBox(@RequestParam("bbox") String bbox) {
        return aircraft.inBox(bbox);
    }

    @Operation(summary = "Latest state of one aircraft",
            description = "icao24 is six hex characters. 404 when the aircraft is not live.")
    @GetMapping("/aircraft/{icao24}")
    public Position one(@PathVariable("icao24") String icao24) {
        return aircraft.one(icao24);
    }

    @Operation(summary = "Recent track of one aircraft",
            description = "minutes = 1 to 120 (default 30). Read from TimescaleDB.")
    @GetMapping("/aircraft/{icao24}/track")
    public Track track(@PathVariable("icao24") String icao24,
            @RequestParam(name = "minutes", required = false) String minutes) {
        return tracks.track(icao24, minutes);
    }

    @Operation(summary = "Find live aircraft by callsign", description = "Exact match, e.g. UAL123.")
    @GetMapping("/search")
    public List<Position> search(@RequestParam("callsign") String callsign) {
        return aircraft.search(callsign);
    }
}
