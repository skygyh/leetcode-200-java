# 第8章 BFS选举与分布式快照

> LC 200/133/994 → ZooKeeper Leader选举 → Chandy-Lamport快照 → 故障传播

---

## 8.1 ZooKeeper Leader选举模拟（BFS投票传播）

```java
import java.util.*;
import java.util.concurrent.*;

/**
 * 模拟ZooKeeper FastLeaderElection:
 * - 每个节点广播自己的投票(myid, zxid)
 * - 收到更优的投票则更新并转发（类似BFS传播）
 * - 超过半数节点投同一个候选人 → 选举完成
 *
 * 对应ZK源码: FastLeaderElection.java → lookForLeader()
 */
public class LeaderElection {

    enum NodeState { LOOKING, LEADING, FOLLOWING }

    static class Vote {
        int candidateId;  // 被投票的节点ID
        long zxid;        // 最大事务ID（越大数据越新）
        int epoch;        // 选举轮次

        Vote(int candidateId, long zxid, int epoch) {
            this.candidateId = candidateId;
            this.zxid = zxid;
            this.epoch = epoch;
        }

        /** 投票优先级：先比zxid，再比candidateId */
        boolean isBetterThan(Vote other) {
            if (this.zxid != other.zxid) return this.zxid > other.zxid;
            return this.candidateId > other.candidateId;
        }

        @Override
        public String toString() {
            return String.format("Vote(node=%d, zxid=%d, epoch=%d)", candidateId, zxid, epoch);
        }
    }

    static class ZKNode {
        final int id;
        final long zxid;
        NodeState state = NodeState.LOOKING;
        Vote currentVote;
        Map<Integer, Vote> receivedVotes = new ConcurrentHashMap<>();

        ZKNode(int id, long zxid) {
            this.id = id;
            this.zxid = zxid;
            this.currentVote = new Vote(id, zxid, 1); // 初始投自己
        }
    }

    private final List<ZKNode> nodes = new ArrayList<>();
    private final int quorum;

    public LeaderElection(int[] nodeIds, long[] zxids) {
        for (int i = 0; i < nodeIds.length; i++) {
            nodes.add(new ZKNode(nodeIds[i], zxids[i]));
        }
        this.quorum = nodeIds.length / 2 + 1;
    }

    /**
     * BFS风格的选举过程：
     * 1. 所有LOOKING节点广播自己的投票（初始投自己）
     * 2. 收到投票后，如果对方的投票更优，则更新自己的投票并重新广播
     * 3. 当某候选人收到Quorum个投票 → 选举结束
     */
    public int elect() {
        System.out.println("=== 开始Leader选举 (quorum=" + quorum + ") ===");

        // BFS队列：存储待处理的投票消息 [发送者ID, 投票]
        Queue<int[]> messageQueue = new LinkedList<>();

        // 第一轮：所有节点广播自己的初始投票
        for (ZKNode node : nodes) {
            node.receivedVotes.put(node.id, node.currentVote);
            // 广播给所有其他节点
            for (ZKNode other : nodes) {
                if (other.id != node.id) {
                    messageQueue.offer(new int[]{node.id, other.id});
                }
            }
        }

        int round = 0;
        while (!messageQueue.isEmpty()) {
            round++;
            int batchSize = messageQueue.size();
            System.out.println("\n--- 第" + round + "轮投票传播 (消息数: " + batchSize + ") ---");

            for (int i = 0; i < batchSize; i++) {
                int[] msg = messageQueue.poll();
                int senderId = msg[0], receiverId = msg[1];
                ZKNode sender = getNode(senderId);
                ZKNode receiver = getNode(receiverId);

                if (receiver.state != NodeState.LOOKING) continue;

                Vote senderVote = sender.currentVote;
                Vote receiverVote = receiver.currentVote;

                // 如果发送者的投票更优，接收者更新自己的投票
                if (senderVote.isBetterThan(receiverVote)) {
                    System.out.printf("  Node-%d 收到 Node-%d 的投票 %s → 更新投票%n",
                        receiverId, senderId, senderVote);
                    receiver.currentVote = new Vote(senderVote.candidateId, senderVote.zxid, senderVote.epoch);

                    // 重新广播更新后的投票（BFS扩散）
                    for (ZKNode other : nodes) {
                        if (other.id != receiverId && other.state == NodeState.LOOKING) {
                            messageQueue.offer(new int[]{receiverId, other.id});
                        }
                    }
                }

                // 记录收到的投票
                receiver.receivedVotes.put(senderId, senderVote);

                // 检查是否达到Quorum
                int leaderId = checkQuorum(receiver);
                if (leaderId != -1) {
                    finalizeElection(leaderId);
                    System.out.println("\n=== 选举完成! Leader = Node-" + leaderId + " ===");
                    return leaderId;
                }
            }
        }

        System.out.println("=== 选举失败（未达成Quorum）===");
        return -1;
    }

    /** 检查某节点收到的投票是否有候选人达到Quorum */
    private int checkQuorum(ZKNode node) {
        Map<Integer, Integer> tally = new HashMap<>();
        for (Vote vote : node.receivedVotes.values()) {
            int count = tally.merge(vote.candidateId, 1, Integer::sum);
            if (count >= quorum) return vote.candidateId;
        }
        // 加上自己的投票
        int selfCandidate = node.currentVote.candidateId;
        int count = tally.merge(selfCandidate, 1, Integer::sum);
        if (count >= quorum) return selfCandidate;
        return -1;
    }

    private void finalizeElection(int leaderId) {
        for (ZKNode node : nodes) {
            node.state = (node.id == leaderId) ? NodeState.LEADING : NodeState.FOLLOWING;
            System.out.printf("  Node-%d → %s%n", node.id, node.state);
        }
    }

    private ZKNode getNode(int id) {
        return nodes.stream().filter(n -> n.id == id).findFirst().orElse(null);
    }

    public static void main(String[] args) {
        // 5个ZK节点，zxid不同（模拟数据不同步程度）
        // Node-3有最大zxid，应该被选为Leader
        int[] ids = {1, 2, 3, 4, 5};
        long[] zxids = {100, 98, 105, 103, 101};

        LeaderElection election = new LeaderElection(ids, zxids);
        int leader = election.elect();
        // 预期: Node-3 (zxid=105最大)
    }
}
```

---

## 8.2 Chandy-Lamport分布式快照（LC 133 Clone Graph扩展）

```java
import java.util.*;

/**
 * Chandy-Lamport分布式一致性快照算法
 * 与LC 133 Clone Graph的关系：
 *   - 深拷贝图 ≈ 捕获分布式系统的一致性快照
 *   - BFS遍历 + 标记已访问 ≈ Marker传播 + 通道记录
 *
 * 算法流程：
 * 1. 发起者记录自己的状态，向所有出边发送Marker
 * 2. 节点首次收到Marker：记录自己状态，向所有出边发Marker
 * 3. 节点从某通道收到Marker：记录该通道自首次Marker后收到的消息
 * 4. 所有通道都收到Marker → 快照完成
 */
public class ChandyLamportSnapshot {

    static class ProcessState {
        String processId;
        Map<String, Object> localState; // 进程本地状态
        Map<String, List<String>> channelState; // 通道中的在途消息

        ProcessState(String id) {
            this.processId = id;
            this.localState = new HashMap<>();
            this.channelState = new HashMap<>();
        }

        @Override
        public String toString() {
            return String.format("Process[%s] state=%s channels=%s", processId, localState, channelState);
        }
    }

    static class Process {
        final String id;
        Map<String, Object> state = new HashMap<>();
        List<String> neighbors = new ArrayList<>(); // 出边（可发送消息的进程）
        boolean markerReceived = false;
        Set<String> markerReceivedFrom = new HashSet<>();
        ProcessState snapshot = null;
        // 记录首次Marker后从各通道收到的消息
        Map<String, List<String>> channelRecording = new HashMap<>();

        Process(String id) { this.id = id; }
    }

    private final Map<String, Process> processes = new LinkedHashMap<>();
    private final Queue<String[]> messageQueue = new LinkedList<>(); // [from, to, type, content]

    public void addProcess(String id, Map<String, Object> initialState) {
        Process p = new Process(id);
        p.state.putAll(initialState);
        processes.put(id, p);
    }

    public void addChannel(String from, String to) {
        processes.get(from).neighbors.add(to);
        processes.get(to).channelRecording.put(from, new ArrayList<>());
    }

    /**
     * 发起快照（BFS Marker传播）
     */
    public Map<String, ProcessState> takeSnapshot(String initiatorId) {
        System.out.println("=== 发起分布式快照 (initiator=" + initiatorId + ") ===\n");

        Process initiator = processes.get(initiatorId);

        // Step 1: 发起者记录自己状态，发送Marker
        initiator.markerReceived = true;
        initiator.snapshot = new ProcessState(initiatorId);
        initiator.snapshot.localState.putAll(initiator.state);
        System.out.println("[" + initiatorId + "] 记录本地状态: " + initiator.state);

        for (String neighbor : initiator.neighbors) {
            messageQueue.offer(new String[]{initiatorId, neighbor, "MARKER", ""});
            System.out.println("[" + initiatorId + "] 发送Marker → " + neighbor);
        }

        // BFS传播Marker
        while (!messageQueue.isEmpty()) {
            String[] msg = messageQueue.poll();
            String from = msg[0], to = msg[1], type = msg[2], content = msg[3];
            Process receiver = processes.get(to);

            if ("MARKER".equals(type)) {
                if (!receiver.markerReceived) {
                    // 首次收到Marker：记录状态，转发Marker
                    receiver.markerReceived = true;
                    receiver.snapshot = new ProcessState(to);
                    receiver.snapshot.localState.putAll(receiver.state);
                    System.out.println("[" + to + "] 首次收到Marker from " + from + "，记录状态: " + receiver.state);

                    // 从from的通道状态为空（因为Marker之前没有在途消息）
                    receiver.snapshot.channelState.put(from, new ArrayList<>());
                    receiver.markerReceivedFrom.add(from);

                    // 向所有出边发送Marker
                    for (String neighbor : receiver.neighbors) {
                        messageQueue.offer(new String[]{to, neighbor, "MARKER", ""});
                        System.out.println("[" + to + "] 转发Marker → " + neighbor);
                    }
                } else {
                    // 已记录状态，记录从该通道收集的消息作为通道状态
                    List<String> channelMsgs = receiver.channelRecording.getOrDefault(from, new ArrayList<>());
                    receiver.snapshot.channelState.put(from, new ArrayList<>(channelMsgs));
                    receiver.markerReceivedFrom.add(from);
                    System.out.println("[" + to + "] 收到Marker from " + from + "，通道消息: " + channelMsgs);
                }
            } else if ("DATA".equals(type)) {
                // 普通消息：如果已收到Marker但此通道还未收到Marker，记录到通道状态
                if (receiver.markerReceived && !receiver.markerReceivedFrom.contains(from)) {
                    receiver.channelRecording.computeIfAbsent(from, k -> new ArrayList<>()).add(content);
                }
            }
        }

        // 收集所有快照
        Map<String, ProcessState> globalSnapshot = new LinkedHashMap<>();
        for (Process p : processes.values()) {
            if (p.snapshot != null) globalSnapshot.put(p.id, p.snapshot);
        }

        System.out.println("\n=== 全局一致性快照 ===");
        globalSnapshot.values().forEach(System.out::println);

        return globalSnapshot;
    }

    public static void main(String[] args) {
        ChandyLamportSnapshot sys = new ChandyLamportSnapshot();

        sys.addProcess("P1", Map.of("balance", 100, "counter", 5));
        sys.addProcess("P2", Map.of("balance", 200, "counter", 3));
        sys.addProcess("P3", Map.of("balance", 150, "counter", 7));

        sys.addChannel("P1", "P2");
        sys.addChannel("P1", "P3");
        sys.addChannel("P2", "P1");
        sys.addChannel("P2", "P3");
        sys.addChannel("P3", "P1");

        sys.takeSnapshot("P1");
    }
}
```

---

## 8.3 故障传播模拟（LC 994 Rotting Oranges → 多源BFS）

```java
import java.util.*;

/**
 * 多源BFS模拟集群故障传播：
 * - 初始故障节点 = 腐烂橘子(源点)
 * - 每轮传播到相邻节点 = BFS一层
 * - 统计故障传播到全集群的时间
 *
 * 对应: 级联故障分析、网络病毒传播模拟
 */
public class FailurePropagation {

    /** 模拟故障传播，返回全部感染所需轮数，-1表示有节点不可达 */
    public static int simulate(int[][] adjacency, Set<Integer> initialFailures) {
        int n = adjacency.length;
        boolean[] infected = new boolean[n];
        Queue<Integer> queue = new LinkedList<>();
        int healthy = 0;

        for (int i = 0; i < n; i++) {
            if (initialFailures.contains(i)) {
                infected[i] = true;
                queue.offer(i);
            } else {
                healthy++;
            }
        }

        if (healthy == 0) return 0;

        int rounds = 0;
        while (!queue.isEmpty()) {
            int size = queue.size();
            boolean spread = false;
            for (int i = 0; i < size; i++) {
                int node = queue.poll();
                for (int j = 0; j < n; j++) {
                    if (adjacency[node][j] == 1 && !infected[j]) {
                        infected[j] = true;
                        queue.offer(j);
                        healthy--;
                        spread = true;
                    }
                }
            }
            if (spread) rounds++;
        }

        return healthy == 0 ? rounds : -1;
    }

    public static void main(String[] args) {
        // 6节点集群拓扑
        int[][] adj = {
            {0,1,1,0,0,0},
            {1,0,0,1,0,0},
            {1,0,0,0,1,0},
            {0,1,0,0,0,1},
            {0,0,1,0,0,1},
            {0,0,0,1,1,0}
        };

        // 节点0初始故障
        int rounds = simulate(adj, Set.of(0));
        System.out.println("单点故障传播轮数: " + rounds);

        // 多点同时故障(节点0和5)
        rounds = simulate(adj, Set.of(0, 5));
        System.out.println("多点故障传播轮数: " + rounds);
    }
}
```
