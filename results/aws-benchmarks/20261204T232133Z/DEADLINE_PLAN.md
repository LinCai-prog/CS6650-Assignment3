# AWS submission schedule and deliverables

Archived schedule. The user subsequently removed the clock constraints and approved the full AWS progression followed by all five comparable AWS tuning profiles. See the [current submission checklist](SUBMISSION_CHECKLIST.md).

The instructor confirmed that a completed 500K baseline, 1M stress and 30-minute endurance run are required on AWS. Whether the five tuning configurations must also be repeated on AWS has not been confirmed. The five completed local configurations are retained with their original metrics and evidence. Local progressive results are preserved separately and do not count as completed AWS runs.

The original AWS baseline and stress files are sealed as failed attempts. Their volumes were below target. They cannot be combined with a later sender session to claim formal completion.

## Sequencing

1. Finish the currently running corrected-guard 30-minute endurance main phase at 743 offered swipes/s, followed by drain and full verification. If the guard fires, preserve the partial results and report the failure.
2. After endurance exits and queues have drained, start a fresh 1M stress rerun on AWS day ID 45 at the existing 1,000/s offered rate, with the same guard settings and 32,000-event warmup. Keep both the original and rerun evidence. Do not run the load generators concurrently.
3. Prepare the combined PDF with whatever AWS results are sealed by 4:45 PM PST and update it after the stress rerun finishes. The validated local PDF is retained as a fallback. If there is no extension, provide a final status suitable for uploading before the existing 5 PM deadline.
4. The outstanding 500K baseline rerun uses fresh AWS day ID 43 and the existing 600/s baseline configuration with the corrected guard. Run it after stress if the extension is confirmed. No teardown is part of this plan.

## Feasibility

At the observed endurance rate, the ongoing test was expected to finish around 4:34 PM including verification. That leaves about 26 minutes until 5 PM. The standard baseline and stress profiles have ideal sending times of 14:47 and 17:55, about 32:42 combined before drainage and verification. Even offering 1,000/s for both with the current warmup and full event counts would take 27:30 before drainage. With two drains and minimal verification and preparation time, a common main-phase sustained rate near or above 1,250/s would be needed to fit. The highest completed AWS qualification measured about 930 commits/s at a 1,000/s offer. The interrupted stress's observed windows and low queues do not establish safe sustained throughput beyond the tested offers. Increasing both workloads to an unverified rate just to fit the clock is not justified by the evidence. Keeping distinct load profiles also preserves the degradation comparison.

All corrected runs retain one-second broker sampling, the five-second freshness limit, and the stop threshold of more than 1,000 ready plus unacknowledged messages on any resort. Paired broker and client observation timestamps are retained. The extension was requested by the user and was not assumed granted.

## Superseding instruction

At 4:06 PM PST the user removed both submission deadlines as execution constraints. The current sequence is endurance, fresh 500K baseline, fresh 1M stress, and then the five AWS batch configurations. The queued stress-first launch was cancelled before any sender started. New workloads use their full counts and pace without a submission-deadline cutoff.
