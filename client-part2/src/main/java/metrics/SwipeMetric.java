package metrics;

import model.SwipeEvent;

import java.time.Instant;

public class SwipeMetric {

    private final Instant sendTimestamp;
    private final Instant responseTimestamp;
    private final double latencyMs;
    private final int statusCode;
    private final int resortID;
    private final String eventId, phase;
    private final int skierID, dayID, liftID, rideTime;

    public SwipeMetric(
            Instant sendTimestamp,
            Instant responseTimestamp,
            double latencyMs,
            int statusCode,
            SwipeEvent event, String phase) {

        this.sendTimestamp = sendTimestamp;
        this.responseTimestamp = responseTimestamp;
        this.latencyMs = latencyMs;
        this.statusCode = statusCode;
        this.resortID = event.getResortID();
        this.skierID = event.getSkierID();
        this.dayID = event.getDayID();
        this.liftID = event.getLiftID();
        this.rideTime = event.getTime();
        this.eventId = event.getEventId(); this.phase = phase;
    }

    public String getEventId() { return eventId; }
    public String getPhase() { return phase; }
    public int getSkierID() { return skierID; }
    public int getDayID() { return dayID; }
    public int getLiftID() { return liftID; }
    public int getRideTime() { return rideTime; }

    public Instant getSendTimestamp() {
        return sendTimestamp;
    }

    public Instant getResponseTimestamp() {
        return responseTimestamp;
    }

    public double getLatencyMs() {
        return latencyMs;
    }

    public int getStatusCode() {
        return statusCode;
    }

    public int getResortID() {
        return resortID;
    }
}
