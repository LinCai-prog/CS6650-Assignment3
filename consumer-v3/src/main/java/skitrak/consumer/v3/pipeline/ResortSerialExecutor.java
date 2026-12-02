package skitrak.consumer.v3.pipeline;

import java.util.ArrayDeque;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Two event mailboxes and one independent, coalescing control slot for a resort. */
final class ResortSerialExecutor {
    enum State { IDLE, SCHEDULED, RUNNING }

    private final Executor pool;
    private final PipelineConfig limits;
    private final Consumer<RuntimeException> onFailure;
    private final LongSupplier nanoTime;
    private final ArrayDeque<Runnable> intake = new ArrayDeque<>();
    private final ArrayDeque<Runnable> completions = new ArrayDeque<>();
    private State state = State.IDLE;
    private Runnable control;
    private int completionStreak;
    private boolean lastWasControl;
    private volatile Thread owner;

    ResortSerialExecutor(Executor pool, PipelineConfig limits, Consumer<RuntimeException> onFailure) {
        this(pool, limits, onFailure, System::nanoTime);
    }

    ResortSerialExecutor(Executor pool, PipelineConfig limits, Consumer<RuntimeException> onFailure,
                         LongSupplier nanoTime) {
        this.pool = pool;
        this.limits = limits;
        this.onFailure = onFailure;
        this.nanoTime = nanoTime;
    }

    synchronized void offerIntake(Runnable task) {
        enqueue(intake, task);
    }

    synchronized void offerCompletion(Runnable task) {
        enqueue(completions, task);
    }

    synchronized boolean offerControl(Runnable signal) {
        if (control != null) {
            return false;
        }
        control = signal;
        try {
            scheduleIfIdle();
        } catch (RuntimeException failure) {
            control = null;
            throw failure;
        }
        return true;
    }

    private void enqueue(ArrayDeque<Runnable> queue, Runnable task) {
        if (queue.size() >= limits.resortCapacity) {
            throw new IllegalStateException("Reserved resort mailbox is full");
        }
        queue.addLast(task);
        try {
            scheduleIfIdle();
        } catch (RuntimeException failure) {
            queue.removeLast();
            throw failure;
        }
    }

    synchronized boolean isIdle() {
        return state == State.IDLE && !hasWork();
    }

    boolean ownsCurrentThread() {
        return owner == Thread.currentThread();
    }

    private void scheduleIfIdle() {
        if (state == State.IDLE) {
            schedule();
        }
    }

    private void schedule() {
        state = State.SCHEDULED;
        try {
            pool.execute(this::drain);
        } catch (RuntimeException failure) {
            state = State.IDLE;
            throw failure;
        }
    }

    private void drain() {
        synchronized (this) {
            state = State.RUNNING;
            owner = Thread.currentThread();
        }
        long start = nanoTime.getAsLong();
        try {
            for (int count = 0; count < limits.quantumTasks; count++) {
                Runnable task;
                synchronized (this) {
                    task = poll();
                }
                if (task == null) {
                    break;
                }
                try {
                    task.run();
                } catch (RuntimeException failure) {
                    onFailure.accept(failure);
                }
                if (nanoTime.getAsLong() - start >= limits.quantumNanos) {
                    break;
                }
            }
        } finally {
            RuntimeException rejected = null;
            synchronized (this) {
                owner = null;
                state = State.IDLE;
                if (hasWork()) {
                    try {
                        schedule();
                    } catch (RuntimeException failure) {
                        rejected = failure;
                    }
                }
            }
            if (rejected != null) {
                onFailure.accept(rejected);
            }
        }
    }

    private boolean hasWork() {
        return control != null || !completions.isEmpty() || !intake.isEmpty();
    }

    private Runnable poll() {
        if (!intake.isEmpty() && (completionStreak >= limits.completionBurst
                || (control == null && completions.isEmpty()))) {
            completionStreak = 0;
            return intake.removeFirst();
        }
        if (control != null || !completions.isEmpty()) {
            if (completionStreak < limits.completionBurst) {
                completionStreak++;
            }
            // A control signal gets a turn when outcomes are absent. Otherwise alternate
            // to let timely outcomes through even when a control task posts another signal.
            if (control != null && (completions.isEmpty() || !lastWasControl)) {
                Runnable signal = control;
                control = null;
                lastWasControl = true;
                return signal;
            }
            lastWasControl = false;
            return completions.removeFirst();
        }
        return null;
    }
}
