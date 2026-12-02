package skitrak.consumer.v3.leaderboard;

import model.LeaderboardUpdate;
import org.junit.jupiter.api.Test;
import skitrak.consumer.v3.LeaderboardVersion;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class BoardTest {
    @Test
    void preservesA2TiesAndOnlyVersionsTopTenChanges() {
        var board = new Board("1", "017", 2, 0);
        for (int i = 10; i < 20; i++) {
            board.restore(Integer.toString(i), 200);
        }
        board.finishRestore();
        assertEquals(2_000_000_000L, board.snapshot().getVersion());
        var updates = new ArrayList<LeaderboardUpdate>();
        board.change("99", 100, "hidden", null, null, false, update -> fail("Off-board update reserved a credit"));
        board.change("99", 101, "live", "source", "aggregated", false, update -> () -> updates.add(update));
        assertEquals(Map.entry("99", 201L), board.snapshot().getStandings().get(0));
        board.change("99", -101, "correction", null, null, true, update -> () -> updates.add(update));
        assertEquals(Map.entry("10", 200L), board.snapshot().getStandings().get(0));
        assertEquals(Map.entry("19", 200L), board.snapshot().getStandings().get(9));
        assertEquals(List.of(2_000_000_001L, 2_000_000_002L),
                List.of(updates.get(0).getVersion(), updates.get(1).getVersion()));
        assertEquals("source", updates.get(0).toJson().get("sourceTimestamp").getAsString());
        assertEquals("aggregated", updates.get(0).toJson().get("aggregatedTimestamp").getAsString());
        assertTrue(updates.get(1).toJson().get("correction").getAsBoolean());
    }

    @Test
    void counterExhaustionFailsBeforeAnyVersionedMutationOrReservation() {
        var board = new Board("1", "1", LeaderboardVersion.MAX_GENERATION, 999_999_998);
        board.change("1", 100, "last", null, null, false, update -> () -> {});
        var last = board.snapshot();
        assertEquals(LeaderboardVersion.encode(LeaderboardVersion.MAX_GENERATION, 999_999_999), last.getVersion());
        assertThrows(IllegalArgumentException.class, () -> board.change(
                "1", 100, "overflow", null, null, false, update -> fail("Exhausted board requested publication")));
        assertSame(last, board.snapshot());
        assertEquals(List.of(Map.entry("1", 100L)), last.getStandings());
    }

    @Test
    void reservationFailureLeavesTheVisibleAndInternalTotalsUnchanged() {
        var board = new Board("1", "1", 1, 0);
        assertThrows(IllegalStateException.class, () -> board.change("1", 100, "first", null, null, false,
                update -> { throw new IllegalStateException("fenced"); }));
        assertTrue(board.snapshot().getStandings().isEmpty());
        board.change("1", 100, "second", null, null, false, update -> () -> {});
        assertEquals(List.of(Map.entry("1", 100L)), board.snapshot().getStandings());
    }

    @Test
    void emptySnapshotsAndProbeCarryTheRecoveredGenerationAndRejectAFence() {
        var active = new AtomicBoolean(true);
        try (var publication = new OrderedPublication(active::get, update -> fail("Unexpected publication"),
                java.time.Duration.ofMillis(1))) {
            var board = new LiveLeaderboard(5, List.of(), active::get, publication, java.time.Clock.systemUTC());
            var probe = new com.google.gson.JsonObject();
            probe.addProperty("type", "generation_probe");
            assertEquals(5, RabbitLeaderboardTransport.reply(probe, board).get("generation").getAsLong());
            assertEquals(5_000_000_000L, board.snapshot("2", "017").getVersion());
            active.set(false);
            assertThrows(IllegalStateException.class, () -> RabbitLeaderboardTransport.reply(probe, board));
            assertThrows(IllegalStateException.class, () -> board.snapshot("2", "017"));
        }
    }
}
