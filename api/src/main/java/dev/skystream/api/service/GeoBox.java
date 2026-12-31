package dev.skystream.api.service;

/** A latitude/longitude rectangle, parsed from "minLon,minLat,maxLon,maxLat". */
public record GeoBox(double minLon, double minLat, double maxLon, double maxLat) {

    /**
     * @param raw        the query value, four comma-separated numbers
     * @param maxSpanDeg widest or tallest the box may be, in degrees
     * @throws InvalidRequestException with a message the client can act on
     */
    public static GeoBox parse(String raw, double maxSpanDeg) {
        if (raw == null || raw.isBlank()) {
            throw new InvalidRequestException("bbox is required: minLon,minLat,maxLon,maxLat");
        }
        String[] parts = raw.split(",", -1);
        if (parts.length != 4) {
            throw new InvalidRequestException(
                    "bbox needs exactly four numbers: minLon,minLat,maxLon,maxLat");
        }
        double[] v = new double[4];
        for (int i = 0; i < 4; i++) {
            try {
                v[i] = Double.parseDouble(parts[i].trim());
            } catch (NumberFormatException e) {
                throw new InvalidRequestException("bbox value '" + parts[i].trim()
                        + "' is not a number");
            }
        }
        return of(v[0], v[1], v[2], v[3], maxSpanDeg);
    }

    /** The same checks for numbers that are already parsed (the WebSocket viewport message). */
    public static GeoBox of(double minLon, double minLat, double maxLon, double maxLat,
            double maxSpanDeg) {
        for (double value : new double[] {minLon, minLat, maxLon, maxLat}) {
            if (!Double.isFinite(value)) {
                throw new InvalidRequestException("bbox values must be finite numbers");
            }
        }
        GeoBox box = new GeoBox(minLon, minLat, maxLon, maxLat);
        box.check(maxSpanDeg);
        return box;
    }

    private void check(double maxSpanDeg) {
        if (minLat < -90 || maxLat > 90 || minLon < -180 || maxLon > 180) {
            throw new InvalidRequestException(
                    "bbox is outside the world: latitude -90 to 90, longitude -180 to 180");
        }
        if (minLon >= maxLon || minLat >= maxLat) {
            throw new InvalidRequestException(
                    "bbox must have minLon < maxLon and minLat < maxLat "
                            + "(a box across the 180th meridian is not supported)");
        }
        if (maxLon - minLon > maxSpanDeg || maxLat - minLat > maxSpanDeg) {
            throw new InvalidRequestException("bbox may be at most " + maxSpanDeg
                    + " degrees wide and tall; zoom in or send several requests");
        }
    }

    public double centerLon() {
        return (minLon + maxLon) / 2;
    }

    public double centerLat() {
        return (minLat + maxLat) / 2;
    }

    public boolean contains(double lat, double lon) {
        return lat >= minLat && lat <= maxLat && lon >= minLon && lon <= maxLon;
    }

    /** Width of the box in kilometres, measured at its centre latitude. */
    public double widthKm() {
        return (maxLon - minLon) * Geo.KM_PER_DEG_LON_AT_EQUATOR
                * Math.cos(Math.toRadians(centerLat()));
    }

    public double heightKm() {
        return (maxLat - minLat) * Geo.KM_PER_DEG_LAT;
    }
}
