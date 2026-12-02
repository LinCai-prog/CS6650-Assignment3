package skitrak.consumer.v3;

import model.LeaderboardUpdate;

/** Numeric versions retain exact integer precision in JSON clients. */
public final class LeaderboardVersion {
    public static final long VERSIONS_PER_GENERATION = LeaderboardUpdate.VERSION_RANGE;
    public static final long MAX_GENERATION = LeaderboardUpdate.MAX_GENERATION;

    private LeaderboardVersion() {}

    public static long encode(long generation, long counter) {
        if (generation < 1 || generation > MAX_GENERATION) {
            throw new IllegalArgumentException("Generation is outside the supported range");
        }
        if (counter < 0 || counter >= VERSIONS_PER_GENERATION) {
            throw new IllegalArgumentException("Counter is outside its generation's version range");
        }
        return generation * VERSIONS_PER_GENERATION + counter;
    }
}
