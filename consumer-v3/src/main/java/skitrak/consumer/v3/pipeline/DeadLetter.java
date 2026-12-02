package skitrak.consumer.v3.pipeline;

/** A failed delivery and the attempt information available to this consumer run. */
public final class DeadLetter {
    public final String eventId;
    public final int resort;
    public final String reason;
    public final String sqlState;
    public final long writeAttempts;
    public final long publishAttempt;
    private final byte[] body;

    DeadLetter(String eventId, int resort, String reason, String sqlState, long writeAttempts,
               long publishAttempt, byte[] body) {
        this.eventId = eventId;
        this.resort = resort;
        this.reason = reason;
        this.sqlState = sqlState;
        this.writeAttempts = writeAttempts;
        this.publishAttempt = publishAttempt;
        this.body = body;
    }

    public byte[] body() { return body == null ? null : body.clone(); }
}
