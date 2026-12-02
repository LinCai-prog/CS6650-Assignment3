package websocket;

/** Run with java -ea; the load client intentionally has no external dependencies. */
public final class LeaderboardUpdateTrackerTest {
    private static String message(long version, long total) {
        return "{\"version\":" + version + ",\"top10\":[{\"rank\":1,\"skierId\":\"1234\",\"totalVertical\":" + total + "}]}";
    }

    public static void main(String[] args) {
        var tracker = new LeaderboardUpdateTracker();
        assert tracker.accept(message(0, 100), true) == LeaderboardUpdateTracker.Result.CHANGED;
        assert tracker.accept(message(1, 100), false) == LeaderboardUpdateTracker.Result.UNCHANGED;
        assert tracker.accept(message(2, 200), false) == LeaderboardUpdateTracker.Result.CHANGED;
        assert tracker.accept(message(2, 200), false) == LeaderboardUpdateTracker.Result.STALE;
        assert tracker.accept(message(1, 100), false) == LeaderboardUpdateTracker.Result.STALE;
        invalid(tracker, "{\"version\":3}");
        invalid(tracker, "{\"version\":3,\"top10\":[{\"rank\":2,\"skierId\":\"1234\",\"totalVertical\":200}]}");
        invalid(tracker, "{\"version\":3,\"top10\":[{\"rank\":1,\"skierId\":\"1234\",\"totalVertical\":200},"
                + "{\"rank\":2,\"skierId\":\"1234\",\"totalVertical\":100}]}");
        invalid(tracker, "{\"version\":3,\"top10\":[{\"rank\":1,\"skierId\":\"1234\",\"totalVertical\":100},"
                + "{\"rank\":2,\"skierId\":\"5678\",\"totalVertical\":200}]}");
        invalid(tracker, message(3, 0));
        invalid(tracker, message(3, 200).replace("]", ",]"));
        assert tracker.accept(message(3, 300), false) == LeaderboardUpdateTracker.Result.CHANGED;
        tracker.reset();
        assert tracker.accept(message(1, 100), false) == LeaderboardUpdateTracker.Result.CHANGED;
        verifyGenerationAndLatencyCohorts();
        System.out.println("LeaderboardUpdateTracker checks passed");
    }

    private static void verifyGenerationAndLatencyCohorts() {
        var subscriber = new LeaderboardSubscriber(null, "unused", 3);
        String baseline = message(2_000_000_000L, 100).substring(1);
        subscriber.processMessage("{\"type\":\"leaderboard_snapshot\",\"resortId\":\"3\",\"dayId\":\"1\","
                + "\"generation\":2," + baseline);
        String frame = "{\"type\":\"leaderboard_update\",\"resortId\":\"3\",\"dayId\":\"1\",\"generation\":2,"
                + "\"sourceTimestamp\":\"2025-01-01T12:00:00-08:00\","
                + "\"serverTimestamp\":\"2025-01-01T20:00:02Z\","
                + "\"aggregatedTimestamp\":\"2025-01-01T20:00:01Z\",";
        subscriber.processMessage(frame + message(2_000_000_002L, 200).substring(1));
        subscriber.processMessage(frame + message(2_000_000_002L, 200).substring(1));
        var correction = frame.replace("leaderboard_update", "leaderboard_snapshot")
                + "\"correction\":true," + message(2_000_000_003L, 100).substring(1);
        subscriber.processMessage(correction);
        subscriber.processMessage(correction);
        assert subscriber.getLastReceivedVersion() == 2_000_000_003L;
        assert subscriber.getDuplicateVersions() == 2;
        assert subscriber.getObservedVersionGaps() == 1;
        assert subscriber.getRecoverySnapshots() == 1;
        assert subscriber.getCorrectionSnapshots() == 1;
        assert subscriber.getPushLatencies().size() == 1;
        assert subscriber.getEndToEndLatencies().get(0) - subscriber.getPushLatencies().get(0) == 2000;
        assert subscriber.getAggregateToClientLatencies().get(0) - subscriber.getPushLatencies().get(0) == 1000;
        subscriber.stop();
    }

    private static void invalid(LeaderboardUpdateTracker tracker, String message) {
        try {
            tracker.accept(message, false);
            throw new AssertionError("Accepted invalid leaderboard: " + message);
        } catch (IllegalArgumentException expected) {
            // Invalid messages must not advance the last accepted version.
        }
    }
}
