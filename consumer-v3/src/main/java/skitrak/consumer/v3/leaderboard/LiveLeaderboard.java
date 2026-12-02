package skitrak.consumer.v3.leaderboard;

import model.LeaderboardUpdate;
import skitrak.consumer.v3.LeaderboardVersion;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Claim;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Outcome;
import skitrak.consumer.v3.storage.OwnerSnapshot.SkierTotal;

import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

/** One visible board per resort and day, restored before the pipeline can open intake. */
public final class LiveLeaderboard implements ConsumerPipeline.ResortWork {
    private final Map<String, Board> boards = new ConcurrentHashMap<>();
    private final long generation;
    private final BooleanSupplier active;
    private final OrderedPublication publication;
    private final Clock clock;

    LiveLeaderboard(long generation, List<SkierTotal> totals, BooleanSupplier active,
                    OrderedPublication publication, Clock clock) {
        LeaderboardVersion.encode(generation, 0);
        this.generation = generation;
        this.active = active;
        this.publication = publication;
        this.clock = clock;
        for (SkierTotal total : totals) {
            board(total.resortId(), total.dayId()).restore(total.skierId(), total.vertical());
        }
        boards.values().forEach(Board::finishRestore);
    }

    public long generation() {
        requireActive();
        return generation;
    }

    public LeaderboardUpdate snapshot(String resort, String day) {
        requireActive();
        Board board = boards.get(key(resort, day));
        return board == null ? new LeaderboardUpdate("snapshot", resort, day,
                LeaderboardVersion.encode(generation, 0), null, null, List.of(), generation, false) : board.snapshot();
    }

    @Override
    public void aggregate(Claim claim) {
        mutate(claim, false);
    }

    @Override
    public void complete(Claim claim, Outcome outcome) {
        if (outcome == Outcome.PERMANENT_ROLLBACK) {
            mutate(claim, true);
        }
    }

    private void mutate(Claim claim, boolean correction) {
        requireActive();
        var swipe = claim.swipe();
        board(Integer.toString(swipe.resort()), swipe.day()).change(swipe.skier(),
                correction ? -swipe.vertical() : swipe.vertical(), swipe.eventId(), swipe.timestamp(),
                clock.instant().toString(), correction, update -> {
                    var credit = correction ? claim.transferCorrectionCredit() : claim.transferLiveCredit();
                    return () -> publication.offer(update, credit::confirm);
                });
    }

    private Board board(String resort, String day) {
        return boards.computeIfAbsent(key(resort, day), ignored -> new Board(resort, day, generation, 0));
    }

    private static String key(String resort, String day) { return resort + ":" + day; }

    private void requireActive() {
        if (!active.getAsBoolean()) {
            throw new FencedLeaderboardException();
        }
    }

    static final class FencedLeaderboardException extends IllegalStateException {
        FencedLeaderboardException() { super("Leaderboard owner is fenced"); }
    }
}
