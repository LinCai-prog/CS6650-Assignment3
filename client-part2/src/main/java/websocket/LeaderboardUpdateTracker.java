package websocket;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Validates the leaderboard schema emitted by the server without extra dependencies. */
final class LeaderboardUpdateTracker {
    enum Result { CHANGED, UNCHANGED, STALE }
    private static final Pattern VERSION = Pattern.compile("\"version\"\\s*:\\s*(\\d+)");
    private static final Pattern GENERATION = Pattern.compile("\"generation\"\\s*:\\s*(\\d+)");
    private static final Pattern CORRECTION = Pattern.compile("\"correction\"\\s*:\\s*true");
    private static final long VERSION_RANGE = 1_000_000_000L;
    private static final Pattern TOP = Pattern.compile("\"top10\"\\s*:\\s*\\[([^\\]]*)\\]");
    private static final Pattern ENTRY = Pattern.compile(
            "\\{\\s*\"rank\"\\s*:\\s*(\\d+)\\s*,\\s*\"skierId\"\\s*:\\s*\"([^\"\\\\]+)\""
                    + "\\s*,\\s*\"totalVertical\"\\s*:\\s*(\\d+)\\s*\\}");
    private long lastVersion = -1;
    private long lastGeneration;
    private long duplicates;
    private long missing;
    private long recoverySnapshots;
    private long correctionSnapshots;
    private List<Map.Entry<String, Long>> previous;

    synchronized void reset() {
        lastVersion = -1;
        lastGeneration = 0;
        previous = null;
    }

    synchronized Result accept(String message, boolean snapshot) {
        var versionMatch = VERSION.matcher(message);
        var topMatch = TOP.matcher(message);
        if (!versionMatch.find() || !topMatch.find()) {
            throw new IllegalArgumentException("Missing leaderboard version or top10");
        }
        long version = Long.parseLong(versionMatch.group(1));
        var generationMatch = GENERATION.matcher(message);
        long generation = generationMatch.find() ? Long.parseLong(generationMatch.group(1)) : 0;
        if (generation > 0 && (generation != version / VERSION_RANGE || generation > 9_007_198L)) {
            throw new IllegalArgumentException("Invalid leaderboard generation");
        }
        if (!snapshot && version == 0) throw new IllegalArgumentException("Invalid update version");
        var entries = new ArrayList<Map.Entry<String, Long>>();
        var skiers = new HashSet<String>();
        String array = topMatch.group(1);
        var matcher = ENTRY.matcher(array);
        int end = 0;
        while (matcher.find()) {
            String separator = array.substring(end, matcher.start()).trim();
            if (!separator.equals(entries.isEmpty() ? "" : ",")
                    || Integer.parseInt(matcher.group(1)) != entries.size() + 1
                    || entries.size() >= 10 || !skiers.add(matcher.group(2))) {
                throw new IllegalArgumentException("Invalid leaderboard entries");
            }
            long total = Long.parseLong(matcher.group(3));
            if (total <= 0) throw new IllegalArgumentException("Invalid vertical total");
            if (!entries.isEmpty()) {
                var previousEntry = entries.get(entries.size() - 1);
                if (previousEntry.getValue() < total
                        || (previousEntry.getValue() == total
                        && previousEntry.getKey().compareTo(matcher.group(2)) > 0)) {
                    throw new IllegalArgumentException("Standings are out of order");
                }
            }
            entries.add(new AbstractMap.SimpleImmutableEntry<>(matcher.group(2), total));
            end = matcher.end();
        }
        if (!array.substring(end).trim().isEmpty()) throw new IllegalArgumentException("Invalid top10 content");
        boolean correction = isCorrection(message);
        if (version <= lastVersion || generation < lastGeneration) {
            if (version == lastVersion && (!snapshot || correction)) duplicates++;
            return Result.STALE;
        }
        if (snapshot && !correction) {
            recoverySnapshots++;
        } else if (generation > 0 && generation == lastGeneration && lastVersion >= 0) {
            missing += version - lastVersion - 1;
        }
        if (correction) correctionSnapshots++;
        boolean changed = !entries.equals(previous);
        lastVersion = version;
        lastGeneration = generation;
        previous = entries;
        return changed ? Result.CHANGED : Result.UNCHANGED;
    }

    synchronized long lastVersion() { return lastVersion; }
    synchronized long duplicates() { return duplicates; }
    synchronized long missing() { return missing; }
    synchronized long recoverySnapshots() { return recoverySnapshots; }
    synchronized long correctionSnapshots() { return correctionSnapshots; }

    static boolean isCorrection(String message) { return CORRECTION.matcher(message).find(); }
}
