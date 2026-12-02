package skitrak.consumer.v3.leaderboard;

import model.LeaderboardUpdate;
import skitrak.consumer.v3.LeaderboardVersion;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;

/** Mutable only on its resort lane after startup. Readers see immutable snapshots. */
final class Board {
    private static final Comparator<Map.Entry<String, Long>> RANK =
            Comparator.<Map.Entry<String, Long>>comparingLong(Map.Entry::getValue)
                    .reversed().thenComparing(Map.Entry::getKey);

    private final String resort;
    private final String day;
    private final long generation;
    private final Map<String, Map.Entry<String, Long>> bySkier = new HashMap<>();
    private final NavigableSet<Map.Entry<String, Long>> ranking = new TreeSet<>(RANK);
    private volatile LeaderboardUpdate snapshot;
    private long counter;

    Board(String resort, String day, long generation, long counter) {
        this.resort = resort;
        this.day = day;
        this.generation = generation;
        this.counter = counter;
        finishRestore();
    }

    void restore(String skier, long vertical) {
        if (vertical <= 0 || bySkier.containsKey(skier)) {
            throw new IllegalArgumentException("Invalid recovered skier total");
        }
        replace(skier, null, Map.entry(skier, vertical));
    }

    void finishRestore() {
        snapshot = frame("snapshot", counter, null, null, topAfter(null, null), false);
    }

    LeaderboardUpdate snapshot() {
        return snapshot;
    }

    /** Validate and reserve before updating the ranking, version, or snapshot. */
    void change(String skier, long verticalDelta, String eventId, String source, String aggregated,
                boolean correction, java.util.function.Function<LeaderboardUpdate, Runnable> reserve) {
        var previous = bySkier.get(skier);
        long newTotal = Math.addExact(previous == null ? 0 : previous.getValue(), verticalDelta);
        if (newTotal < 0) {
            throw new IllegalStateException("Correction exceeds skier total");
        }
        var next = newTotal == 0 ? null : Map.entry(skier, newTotal);
        var top = topAfter(previous, next);
        if (snapshot.getStandings().equals(top)) {
            replace(skier, previous, next);
            return;
        }
        long nextCounter = counter + 1;
        var update = frame(eventId, nextCounter, source, aggregated, top, correction);
        Runnable publish = reserve.apply(update);
        replace(skier, previous, next);
        counter = nextCounter;
        snapshot = update;
        publish.run();
    }

    private void replace(String skier, Map.Entry<String, Long> previous, Map.Entry<String, Long> next) {
        if (previous != null) {
            ranking.remove(previous);
        }
        if (next == null) {
            bySkier.remove(skier);
        } else {
            ranking.add(next);
            bySkier.put(skier, next);
        }
    }

    private List<Map.Entry<String, Long>> topAfter(Map.Entry<String, Long> previous, Map.Entry<String, Long> next) {
        var top = new ArrayList<Map.Entry<String, Long>>(LeaderboardUpdate.TOP_N + 1);
        for (var row : ranking) {
            if (row != previous) {
                top.add(row);
            }
            if (top.size() == LeaderboardUpdate.TOP_N) {
                break;
            }
        }
        if (next != null) {
            top.add(next);
            top.sort(RANK);
            if (top.size() > LeaderboardUpdate.TOP_N) {
                top.remove(top.size() - 1);
            }
        }
        return top;
    }

    private LeaderboardUpdate frame(String eventId, long suffix, String source, String aggregated,
                                    List<Map.Entry<String, Long>> top, boolean correction) {
        return new LeaderboardUpdate(eventId, resort, day, LeaderboardVersion.encode(generation, suffix),
                source, aggregated, top, generation, correction);
    }
}
