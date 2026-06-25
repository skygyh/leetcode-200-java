# 第9章 K路归并与LSM-Tree

> LC 23 Merge K Sorted Lists → RocksDB Compaction → Kafka Log Compaction

---

## 9.1 K路有序归并（LC 23 原题实现）

```java
public class MergeKSortedLists {

    public ListNode mergeKLists(ListNode[] lists) {
        PriorityQueue<ListNode> pq = new PriorityQueue<>((a, b) -> a.val - b.val);
        for (ListNode head : lists)
            if (head != null) pq.offer(head);

        ListNode dummy = new ListNode(0), tail = dummy;
        while (!pq.isEmpty()) {
            ListNode min = pq.poll();
            tail.next = min;
            tail = tail.next;
            if (min.next != null) pq.offer(min.next);
        }
        return dummy.next;
    }
}
```

---

## 9.2 LSM-Tree SSTable Compaction模拟

```java
import java.util.*;

/**
 * 模拟LevelDB/RocksDB的LSM-Tree Compaction:
 *
 * 写入流程:
 *   Write → MemTable (内存红黑树) → flush → Level-0 SSTable
 *
 * Compaction流程 (K路归并):
 *   Level-N的多个SSTable → 归并排序 → 写入Level-(N+1)的新SSTable
 *   - 对应LC 23的最小堆K路归并
 *   - 相同key只保留最新版本（去重）
 *   - 标记为DELETE的key在Compaction时删除（墓碑清理）
 *
 * 对应RocksDB源码:
 *   db/compaction/compaction_job.cc → ProcessKeyValueCompaction()
 *   table/merging_iterator.cc → MergingIterator (最小堆)
 */
public class LSMTreeSimulator {

    enum OpType { PUT, DELETE }

    static class KVEntry implements Comparable<KVEntry> {
        String key;
        String value;
        long sequenceNumber; // 版本号，越大越新
        OpType op;

        KVEntry(String key, String value, long seq, OpType op) {
            this.key = key;
            this.value = value;
            this.sequenceNumber = seq;
            this.op = op;
        }

        @Override
        public int compareTo(KVEntry other) {
            int cmp = this.key.compareTo(other.key);
            if (cmp != 0) return cmp;
            return Long.compare(other.sequenceNumber, this.sequenceNumber); // 同key新版本优先
        }

        @Override
        public String toString() {
            return String.format("{%s=%s, seq=%d, op=%s}", key, value, sequenceNumber, op);
        }
    }

    /** SSTable: 有序的KV列表（不可变） */
    static class SSTable {
        final int level;
        final List<KVEntry> entries;

        SSTable(int level, List<KVEntry> entries) {
            this.level = level;
            this.entries = Collections.unmodifiableList(entries);
        }

        String minKey() { return entries.isEmpty() ? "" : entries.get(0).key; }
        String maxKey() { return entries.isEmpty() ? "" : entries.get(entries.size() - 1).key; }

        @Override
        public String toString() {
            return String.format("SSTable[L%d, keys=%d, range=%s~%s]",
                level, entries.size(), minKey(), maxKey());
        }
    }

    // MemTable: 内存中有序（模拟红黑树/跳表）
    private final TreeMap<String, KVEntry> memTable = new TreeMap<>();
    private final int memTableSizeLimit;
    private long sequenceNumber = 0;

    // 多层SSTable
    private final List<List<SSTable>> levels; // levels.get(i) = Level-i的所有SSTable
    private final int maxLevelCount;
    private final int level0CompactionTrigger;

    public LSMTreeSimulator(int memTableSize, int maxLevels, int l0Trigger) {
        this.memTableSizeLimit = memTableSize;
        this.maxLevelCount = maxLevels;
        this.level0CompactionTrigger = l0Trigger;
        this.levels = new ArrayList<>();
        for (int i = 0; i < maxLevels; i++) levels.add(new ArrayList<>());
    }

    /** 写入 */
    public void put(String key, String value) {
        sequenceNumber++;
        memTable.put(key, new KVEntry(key, value, sequenceNumber, OpType.PUT));
        if (memTable.size() >= memTableSizeLimit) {
            flushMemTable();
        }
    }

    /** 删除（写入墓碑标记） */
    public void delete(String key) {
        sequenceNumber++;
        memTable.put(key, new KVEntry(key, null, sequenceNumber, OpType.DELETE));
        if (memTable.size() >= memTableSizeLimit) flushMemTable();
    }

    /** 查找（从MemTable → L0 → L1 → ... 逐层查找） */
    public String get(String key) {
        // 1. 查MemTable
        KVEntry entry = memTable.get(key);
        if (entry != null) return entry.op == OpType.DELETE ? null : entry.value;

        // 2. 从Level-0开始逐层查找（Level-0内可能有重叠）
        for (int level = 0; level < maxLevelCount; level++) {
            List<SSTable> ssTables = levels.get(level);
            // 从新到旧搜索
            for (int i = ssTables.size() - 1; i >= 0; i--) {
                SSTable sst = ssTables.get(i);
                // 二分查找
                int idx = Collections.binarySearch(sst.entries,
                    new KVEntry(key, null, Long.MAX_VALUE, OpType.PUT));
                if (idx < 0) idx = -(idx + 1);
                if (idx < sst.entries.size() && sst.entries.get(idx).key.equals(key)) {
                    KVEntry found = sst.entries.get(idx);
                    return found.op == OpType.DELETE ? null : found.value;
                }
            }
        }
        return null;
    }

    /** MemTable → Level-0 SSTable */
    private void flushMemTable() {
        if (memTable.isEmpty()) return;
        List<KVEntry> entries = new ArrayList<>(memTable.values());
        SSTable sst = new SSTable(0, entries);
        levels.get(0).add(sst);
        System.out.println("[Flush] MemTable → " + sst);
        memTable.clear();

        // 检查是否需要L0 Compaction
        if (levels.get(0).size() >= level0CompactionTrigger) {
            compact(0);
        }
    }

    /**
     * Compaction: 将Level-N的SSTable归并到Level-(N+1)
     * 核心: K路归并（最小堆），同key只保留最新版本，DELETE标记在最底层删除
     */
    private void compact(int level) {
        if (level >= maxLevelCount - 1) return;

        List<SSTable> sourceSSTables = levels.get(level);
        if (sourceSSTables.isEmpty()) return;

        System.out.printf("[Compaction] Level-%d (%d SSTables) → Level-%d%n",
            level, sourceSSTables.size(), level + 1);

        // 收集所有需要合并的SSTable（包括Level+1中有key重叠的）
        List<SSTable> toMerge = new ArrayList<>(sourceSSTables);
        // 简化：Level+1的所有SSTable也参与合并
        toMerge.addAll(levels.get(level + 1));

        // === K路归并（最小堆） ===
        PriorityQueue<int[]> pq = new PriorityQueue<>((a, b) -> {
            KVEntry ea = toMerge.get(a[0]).entries.get(a[1]);
            KVEntry eb = toMerge.get(b[0]).entries.get(b[1]);
            return ea.compareTo(eb);
        });

        // 初始化：每个SSTable的第一个entry入堆
        for (int i = 0; i < toMerge.size(); i++) {
            if (!toMerge.get(i).entries.isEmpty()) {
                pq.offer(new int[]{i, 0}); // [SSTable索引, entry索引]
            }
        }

        List<KVEntry> merged = new ArrayList<>();
        String lastKey = null;

        while (!pq.isEmpty()) {
            int[] top = pq.poll();
            KVEntry entry = toMerge.get(top[0]).entries.get(top[1]);

            // 同key只保留第一个（seq最大的，因为排序时同key新版本在前）
            if (!entry.key.equals(lastKey)) {
                // 在最底层可以丢弃DELETE标记
                if (entry.op == OpType.DELETE && level + 1 == maxLevelCount - 1) {
                    // 墓碑清理：不写入结果
                    System.out.println("  [GC] 清理墓碑: " + entry.key);
                } else {
                    merged.add(entry);
                }
                lastKey = entry.key;
            }

            // 推进该SSTable的指针
            if (top[1] + 1 < toMerge.get(top[0]).entries.size()) {
                pq.offer(new int[]{top[0], top[1] + 1});
            }
        }

        // 清空原Level，写入新SSTable到Level+1
        levels.get(level).clear();
        levels.get(level + 1).clear();
        if (!merged.isEmpty()) {
            SSTable newSST = new SSTable(level + 1, merged);
            levels.get(level + 1).add(newSST);
            System.out.println("  [Result] " + newSST);
        }
    }

    public void printStatus() {
        System.out.println("\n=== LSM-Tree Status ===");
        System.out.println("MemTable: " + memTable.size() + " entries");
        for (int i = 0; i < maxLevelCount; i++) {
            List<SSTable> ssts = levels.get(i);
            if (!ssts.isEmpty()) {
                System.out.printf("Level-%d: %d SSTables%n", i, ssts.size());
                ssts.forEach(sst -> System.out.println("  " + sst));
            }
        }
    }

    // ========== 使用示例 ==========
    public static void main(String[] args) {
        // MemTable大小4，L0触发Compaction阈值2，共3层
        LSMTreeSimulator lsm = new LSMTreeSimulator(4, 3, 2);

        // 写入数据
        lsm.put("user:1", "Alice");
        lsm.put("user:2", "Bob");
        lsm.put("user:3", "Charlie");
        lsm.put("user:4", "David");    // 触发flush → L0

        lsm.put("user:2", "Bob_v2");   // 更新user:2
        lsm.put("user:5", "Eve");
        lsm.delete("user:3");           // 删除user:3
        lsm.put("user:6", "Frank");    // 触发flush + compaction

        lsm.printStatus();

        // 查询
        System.out.println("\n=== 查询 ===");
        System.out.println("user:1 = " + lsm.get("user:1")); // Alice
        System.out.println("user:2 = " + lsm.get("user:2")); // Bob_v2 (最新版本)
        System.out.println("user:3 = " + lsm.get("user:3")); // null (已删除)
        System.out.println("user:5 = " + lsm.get("user:5")); // Eve
    }
}
```

---

## 9.3 Kafka Log Compaction模拟

```java
import java.util.*;

/**
 * Kafka日志压缩(Log Compaction)：
 * - 保留每个key的最新value，删除旧版本
 * - 类似LSM-Tree Compaction + 去重
 * - value为null表示墓碑(tombstone)
 *
 * 对应Kafka源码: log/LogCleaner.scala → cleanSegments()
 */
public class KafkaLogCompaction {

    static class Record {
        long offset;
        String key;
        String value; // null = 墓碑

        Record(long offset, String key, String value) {
            this.offset = offset;
            this.key = key;
            this.value = value;
        }

        @Override
        public String toString() {
            return String.format("[%d] %s=%s", offset, key, value == null ? "<DELETE>" : value);
        }
    }

    /** 日志压缩：保留每个key的最新record */
    public static List<Record> compact(List<Record> log) {
        System.out.println("压缩前 (" + log.size() + " records):");
        log.forEach(r -> System.out.println("  " + r));

        // 第一遍：找到每个key的最大offset
        Map<String, Long> latestOffset = new HashMap<>();
        for (Record r : log) {
            latestOffset.merge(r.key, r.offset, Math::max);
        }

        // 第二遍：只保留最新版本，跳过旧版本
        List<Record> compacted = new ArrayList<>();
        for (Record r : log) {
            if (r.offset == latestOffset.get(r.key)) {
                if (r.value != null) { // 墓碑在一段时间后清理
                    compacted.add(r);
                }
            }
        }

        System.out.println("\n压缩后 (" + compacted.size() + " records):");
        compacted.forEach(r -> System.out.println("  " + r));

        return compacted;
    }

    public static void main(String[] args) {
        List<Record> log = List.of(
            new Record(0, "user:1", "Alice"),
            new Record(1, "user:2", "Bob"),
            new Record(2, "user:1", "Alice_v2"),     // 更新
            new Record(3, "user:3", "Charlie"),
            new Record(4, "user:2", null),            // 删除Bob
            new Record(5, "user:1", "Alice_v3"),     // 再次更新
            new Record(6, "user:4", "David"),
            new Record(7, "user:3", "Charlie_v2")    // 更新
        );

        compact(log);
        // 结果: user:1=Alice_v3, user:3=Charlie_v2, user:4=David
        // user:2被删除(墓碑清理)
    }
}
```
