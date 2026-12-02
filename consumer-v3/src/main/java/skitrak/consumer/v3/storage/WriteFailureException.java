package skitrak.consumer.v3.storage;

import java.sql.SQLException;

/** Preserves JDBC evidence about whether a failed attempt could have committed. */
public final class WriteFailureException extends SQLException {
    public enum CommitStatus { NOT_COMMITTED, COMMIT_UNKNOWN }

    private final CommitStatus commitStatus;

    WriteFailureException(CommitStatus commitStatus, SQLException cause) {
        super(cause.getMessage(), cause.getSQLState(), cause.getErrorCode(), cause);
        this.commitStatus = commitStatus;
    }

    public CommitStatus commitStatus() { return commitStatus; }
}
