# JVM heap footprint of exact swipe event ID sets

The original standalone measurement ran on Darwin arm64 with `javac 25.0.2` and this JDK. [Source](SetProbe.java) · [Original stdout](original-output.txt)

```text
openjdk version "25.0.2" 2026-01-20
OpenJDK Runtime Environment (build 25.0.2+10-69)
OpenJDK 64-Bit Server VM (build 25.0.2+10-69, mixed mode, sharing)
```

Each measurement process used `-Xms128m -Xmx1536m` and the JDK's default garbage collector. A separate JVM flag inspection showed compressed object and class pointers enabled, compact strings enabled, compact object headers disabled, and 8-byte object alignment.

## Reproduce

From the Assignment3 root, compile the standalone probe and run each key representation in its own JVM. The 10M-string test needs enough machine memory for a JVM with a 1.5 GiB heap. The commands print new results to the terminal.

```sh
probe_dir=$(mktemp -d)
javac -version
java -version
java -Xms128m -Xmx1536m -XX:+PrintFlagsFinal -version 2>&1 \
  | grep -E 'UseCompressedOops|UseCompressedClassPointers|UseCompactObjectHeaders|CompactStrings|ObjectAlignmentInBytes|UseG1GC'
javac -d "$probe_dir" results/consumer-memory/event-id-set/SetProbe.java
java -Xms128m -Xmx1536m -cp "$probe_dir" SetProbe String
java -Xms128m -Xmx1536m -cp "$probe_dir" SetProbe UUID
```

## Method

The probe warms up UUID generation and hashing, then measures an empty `HashSet` baseline. In each process, one default `HashSet` grows through 500K, 1M, 5M, and 10M distinct synthetic IDs. A seeded generator creates repeatable keys, and the sequence number guarantees distinct IDs. String mode stores the 36-character UUID text. UUID mode stores the UUID object. At the baseline and at each checkpoint, the probe calls `System.gc()`, waits 100 ms, and reads used heap from `MemoryMXBean`. It verifies the set size and keeps the set reachable through the last measurement. Each reported delta is measured heap above the empty-set baseline, in bytes and MiB.

## Original results

| Retained IDs | String estimate | String measured | UUID estimate | UUID measured |
|---:|---:|---:|---:|---:|
| 500,000 | 57.4 MiB | 58.43 MiB | 34.5 MiB | 35.57 MiB |
| 1,000,000 | 114.8 MiB | 116.07 MiB | 69.0 MiB | 70.36 MiB |
| 5,000,000 | 566.1 MiB | 567.45 MiB | 337.2 MiB | 338.61 MiB |
| 10,000,000 | 1,132.1 MiB | 1,133.72 MiB | 674.4 MiB | 675.83 MiB |

The theoretical model uses a 32-byte hash node, a 24-byte `String` with a 56-byte backing array or a 32-byte `UUID`, and four bytes per backing-table slot. The table capacity is the next power of two at or above `entries / 0.75`. The model omits fixed object overhead and possible collision tree nodes. The JVM figures are one post-GC heap delta at each checkpoint. JDK layout, collector behavior, and allocator conditions can change the result. The probe measures neither whole-consumer heap nor process RSS, transient resize peaks, throughput, or latency. Use the A3 endurance run to measure those application-level effects.

The reproduction run selected G1 under the recorded heap flags and completed all eight checkpoints. It reproduced the String measurements to two decimal places. Its UUID measurements were 35.57, 70.36, 338.58, and 675.89 MiB. The raw output above records the original run.
