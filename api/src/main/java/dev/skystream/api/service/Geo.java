package dev.skystream.api.service;

/** Small geometry helpers. */
public final class Geo {

    public static final double EARTH_RADIUS_NM = 3440.065;
    public static final double KM_PER_DEG_LAT = 110.574;
    public static final double KM_PER_DEG_LON_AT_EQUATOR = 111.320;

    private Geo() {}

    /** Great-circle distance in nautical miles (haversine). */
    public static double distanceNm(double lat1, double lon1, double lat2, double lon2) {
        double p1 = Math.toRadians(lat1);
        double p2 = Math.toRadians(lat2);
        double dp = p2 - p1;
        double dl = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dp / 2) * Math.sin(dp / 2)
                + Math.cos(p1) * Math.cos(p2) * Math.sin(dl / 2) * Math.sin(dl / 2);
        return 2 * EARTH_RADIUS_NM * Math.asin(Math.min(1.0, Math.sqrt(a)));
    }
}
