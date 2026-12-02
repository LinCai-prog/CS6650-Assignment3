package skitrak.consumer.v3.storage;

import java.sql.SQLException;

/** This owner's generation can no longer be used for writing or live publication. */
public final class FencedOutException extends SQLException {
    FencedOutException(long expected, Long observed) {
        super("Consumer generation " + expected + " is fenced out"
                + (observed == null ? "" : " by generation " + observed), "SK001");
    }
}
