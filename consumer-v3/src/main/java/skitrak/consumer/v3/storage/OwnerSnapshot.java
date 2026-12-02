package skitrak.consumer.v3.storage;

import java.util.Collections;
import java.util.List;
import java.util.Set;

/** Startup state from one committed, read-only PostgreSQL snapshot. */
public final class OwnerSnapshot {
    private final long generation;
    private final Set<String> eventIds;
    private final List<SkierTotal> totals;

    // The restore transaction exclusively owns these collections until handoff.
    OwnerSnapshot(long generation, Set<String> eventIds, List<SkierTotal> totals) {
        this.generation = generation;
        this.eventIds = Collections.unmodifiableSet(eventIds);
        this.totals = Collections.unmodifiableList(totals);
    }

    public long generation() { return generation; }
    public Set<String> eventIds() { return eventIds; }
    public List<SkierTotal> totals() { return totals; }

    public static final class SkierTotal {
        private final String resortId;
        private final String dayId;
        private final String skierId;
        private final long vertical;

        SkierTotal(String resortId, String dayId, String skierId, long vertical) {
            this.resortId = resortId;
            this.dayId = dayId;
            this.skierId = skierId;
            this.vertical = vertical;
        }

        public String resortId() { return resortId; }
        public String dayId() { return dayId; }
        public String skierId() { return skierId; }
        public long vertical() { return vertical; }
    }
}
