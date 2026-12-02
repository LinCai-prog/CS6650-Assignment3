import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.ref.Reference;
import java.util.HashSet;
import java.util.SplittableRandom;
import java.util.UUID;

public class SetProbe {
    private static final MemoryMXBean MEMORY = ManagementFactory.getMemoryMXBean();

    private static Object key(SplittableRandom random, int sequence, boolean strings) {
        long high = (random.nextLong() & 0xffffffffffff0fffL) | 0x4000L;
        UUID uuid = new UUID(high, Long.MIN_VALUE | sequence);
        return strings ? uuid.toString() : uuid;
    }

    private static long usedAfterGc() throws InterruptedException {
        System.gc();
        Thread.sleep(100);
        return MEMORY.getHeapMemoryUsage().getUsed();
    }

    public static void main(String[] args) throws Exception {
        boolean strings = args[0].equals("String");
        SplittableRandom random = new SplittableRandom(6650);
        for (int sequence = 0; sequence < 20000; sequence++) {
            key(random, sequence, strings).hashCode();
        }
        HashSet<Object> ids = new HashSet<>();
        long baseline = usedAfterGc();
        int last = 0;
        for (int target : new int[]{500000, 1000000, 5000000, 10000000}) {
            for (int sequence = last; sequence < target; sequence++) {
                ids.add(key(random, sequence, strings));
            }
            long used = usedAfterGc();
            if (ids.size() != target) {
                throw new AssertionError("Unexpected number of ids: " + ids.size());
            }
            System.out.printf("%s %d %.2f MiB heap delta (%d bytes)%n",
                              args[0], target, (used - baseline) / 1048576.0, used - baseline);
            last = target;
        }
        Reference.reachabilityFence(ids);
    }
}
