package skitrak.consumer.v3.pipeline;

import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.WriteFailureException;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.regex.Pattern;

/** Database error classification for the current record_swipes contract. */
final class WriteRecovery {
    enum Disposition { DURABLE, RETRY, INVALID, STOP, FENCED }

    private static final Pattern RECORD_ERROR = Pattern.compile(
            "^(?:ERROR: )?(Invalid or missing [a-zA-Z ]+ in A2 swipe at array position ([1-9][0-9]*))(?:\\R|$)");

    final Disposition disposition;
    final int invalidPosition;
    final String invalidReason;

    private WriteRecovery(Disposition disposition, int invalidPosition, String invalidReason) {
        this.disposition = disposition;
        this.invalidPosition = invalidPosition;
        this.invalidReason = invalidReason;
    }

    static WriteRecovery classify(SQLException failure, int batchSize) {
        if (failure == null) return outcome(Disposition.DURABLE);
        if (failure instanceof FencedOutException) return outcome(Disposition.FENCED);
        String state = failure.getSQLState();
        if (state != null && (state.startsWith("42") || state.startsWith("28") || state.startsWith("SK"))) {
            return outcome(Disposition.STOP);
        }
        if (failure instanceof WriteFailureException) {
            var evidence = ((WriteFailureException) failure).commitStatus();
            if (evidence == WriteFailureException.CommitStatus.COMMIT_UNKNOWN) return outcome(Disposition.RETRY);
            if ("22023".equals(state) && failure.getMessage() != null) {
                var match = RECORD_ERROR.matcher(failure.getMessage());
                if (match.find() && match.group(2).length() <= 9) {
                    int position = Integer.parseInt(match.group(2));
                    if (position <= batchSize) return new WriteRecovery(Disposition.INVALID, position, match.group(1));
                }
            }
        }
        Throwable cause = failure instanceof WriteFailureException ? failure.getCause() : failure;
        if (cause instanceof SQLTransientException || cause instanceof SQLRecoverableException
                || (state != null && (state.startsWith("08") || state.startsWith("40") || state.startsWith("53")
                    || state.matches("57P0[123]|57014|55P03")))) {
            return outcome(Disposition.RETRY);
        }
        // Missing commit evidence never authorizes compensation.
        return outcome(failure instanceof WriteFailureException ? Disposition.STOP : Disposition.RETRY);
    }

    private static WriteRecovery outcome(Disposition disposition) {
        return new WriteRecovery(disposition, 0, null);
    }
}
