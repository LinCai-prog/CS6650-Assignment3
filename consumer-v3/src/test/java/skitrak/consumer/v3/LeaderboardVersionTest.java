package skitrak.consumer.v3;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LeaderboardVersionTest {
    @Test
    void adjacentGenerationRangesDoNotOverlap() {
        assertEquals(1_000_000_000L, LeaderboardVersion.encode(1, 0));
        assertEquals(1_999_999_999L, LeaderboardVersion.encode(1, 999_999_999));
        assertEquals(2_000_000_000L, LeaderboardVersion.encode(2, 0));
    }

    @Test
    void maximumGenerationReservesACompleteSafeIntegerRange() {
        long safeMaximum = (1L << 53) - 1;
        assertEquals(9_007_198L, LeaderboardVersion.MAX_GENERATION);
        assertTrue(LeaderboardVersion.encode(LeaderboardVersion.MAX_GENERATION, 999_999_999) <= safeMaximum);
        assertTrue((LeaderboardVersion.MAX_GENERATION + 1) * LeaderboardVersion.VERSIONS_PER_GENERATION
                + 999_999_999 > safeMaximum);
    }

    @Test
    void invalidValuesCannotWrapOrOverlap() {
        assertThrows(IllegalArgumentException.class, () -> LeaderboardVersion.encode(0, 0));
        assertThrows(IllegalArgumentException.class,
                () -> LeaderboardVersion.encode(LeaderboardVersion.MAX_GENERATION + 1, 0));
        assertThrows(IllegalArgumentException.class, () -> LeaderboardVersion.encode(1, -1));
        assertThrows(IllegalArgumentException.class,
                () -> LeaderboardVersion.encode(1, LeaderboardVersion.VERSIONS_PER_GENERATION));
    }
}
