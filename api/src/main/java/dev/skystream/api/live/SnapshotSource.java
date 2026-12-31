package dev.skystream.api.live;

import dev.skystream.api.service.GeoBox;

/** Adds what is known elsewhere (Redis) about a map view to the live map. */
@FunctionalInterface
interface SnapshotSource {

    /** Must not throw: when the source is down, the live map alone answers. */
    void fill(LiveMap map, GeoBox box);
}
