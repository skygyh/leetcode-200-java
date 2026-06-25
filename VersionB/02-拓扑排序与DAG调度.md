# 第2章 拓扑排序与DAG调度

> LC 207/210 拓扑排序 → Spark DAG调度 → Flink JobGraph → Maven依赖解析

---

## 2.1 标准拓扑排序（LC 210 原题实现）

```java
/**
 * BFS拓扑排序（Kahn算法）
 * 对应Spark DAGScheduler中Stage的提交顺序
 */
public class TopologicalSort {

    public int[] findOrder(int numCourses, int[][] prerequisites) {
        int[] inDegree = new int[numCourses];
        List<List<Integer>> graph = new ArrayList<>();
        for (int i = 0; i < numCourses; i++) graph.add(new ArrayList<>());

        for (int[] pre : prerequisites) {
            graph.get(pre[1]).add(pre[0]);
            inDegree[pre[0]]++;
        }

        Queue<Integer> queue = new LinkedList<>();
        for (int i = 0; i < numCourses; i++)
            if (inDegree[i] == 0) queue.offer(i);

        int[] order = new int[numCourses];
        int idx = 0;
        while (!queue.isEmpty()) {
            int node = queue.poll();
            order[idx++] = node;
            for (int next : graph.get(node))
                if (--inDegree[next] == 0) queue.offer(next);
        }
        return idx == numCourses ? order : new int[0]; // 空数组=有环
    }
}
```

---

## 2.2 DAG任务调度器（模拟Spark DAGScheduler）

```java
import java.util.*;
import java.util.concurrent.*;

/**
 * 模拟Spark DAGScheduler:
 * - Task有依赖关系形成DAG
 * - 入度为0的Task先提交执行（类似Kahn算法）
 * - 某Task完成后减少后继入度，新的入度为0的Task加入就绪队列
 *
 * 对应Spark源码: DAGScheduler.submitStage()
 *   → 检查父Stage是否完成
 *   → 未完成则先提交父Stage（递归）
 *   → 已完成则提交当前Stage的TaskSet
 */
public class DAGTaskScheduler {

    enum TaskState { PENDING, RUNNING, COMPLETED, FAILED }

    static class Task {
        final String name;
        final Runnable action;
        volatile TaskState state = TaskState.PENDING;

        Task(String name, Runnable action) {
            this.name = name;
            this.action = action;
        }
    }

    private final Map<String, Task> tasks = new LinkedHashMap<>();
    private final Map<String, List<String>> graph = new HashMap<>();    // task -> 后继
    private final Map<String, List<String>> revGraph = new HashMap<>(); // task -> 前驱
    private final Map<String, Integer> inDegree = new HashMap<>();

    public void addTask(String name, Runnable action) {
        tasks.put(name, new Task(name, action));
        graph.putIfAbsent(name, new ArrayList<>());
        revGraph.putIfAbsent(name, new ArrayList<>());
        inDegree.putIfAbsent(name, 0);
    }

    /** 添加依赖：before 必须在 after 之前执行 */
    public void addDependency(String before, String after) {
        graph.get(before).add(after);
        revGraph.get(after).add(before);
        inDegree.merge(after, 1, Integer::sum);
    }

    /**
     * 执行DAG：拓扑排序 + 并行执行无依赖任务
     * 类似Spark的Stage提交：
     *   Level 0: 无依赖的Stage先提交
     *   Level 1: 上一层完成后，新的无依赖Stage加入
     */
    public boolean execute(int parallelism) throws InterruptedException {
        // 1. 检测环（拓扑排序验证）
        if (hasCycle()) {
            System.err.println("[DAGScheduler] 检测到循环依赖，拒绝执行");
            return false;
        }

        ExecutorService pool = Executors.newFixedThreadPool(parallelism);
        Map<String, Integer> remaining = new HashMap<>(inDegree);
        CountDownLatch allDone = new CountDownLatch(tasks.size());
        Queue<String> readyQueue = new ConcurrentLinkedQueue<>();

        // 2. 入度为0的任务加入就绪队列
        for (Map.Entry<String, Integer> e : remaining.entrySet())
            if (e.getValue() == 0) readyQueue.offer(e.getKey());

        System.out.println("[DAGScheduler] 开始执行，共 " + tasks.size() + " 个任务");

        // 3. 调度循环
        while (allDone.getCount() > 0) {
            String taskName;
            while ((taskName = readyQueue.poll()) != null) {
                Task task = tasks.get(taskName);
                task.state = TaskState.RUNNING;
                final String tn = taskName;
                pool.submit(() -> {
                    try {
                        System.out.println("  [执行] " + tn + " (线程: " + Thread.currentThread().getName() + ")");
                        task.action.run();
                        task.state = TaskState.COMPLETED;
                        System.out.println("  [完成] " + tn);

                        // 完成后减少后继入度（类似Spark的taskEnded回调）
                        for (String next : graph.get(tn)) {
                            synchronized (remaining) {
                                int newDegree = remaining.merge(next, -1, Integer::sum);
                                if (newDegree == 0) readyQueue.offer(next);
                            }
                        }
                    } catch (Exception e) {
                        task.state = TaskState.FAILED;
                        System.err.println("  [失败] " + tn + ": " + e.getMessage());
                    } finally {
                        allDone.countDown();
                    }
                });
            }
            Thread.sleep(10); // 避免忙等
        }

        pool.shutdown();
        pool.awaitTermination(60, TimeUnit.SECONDS);

        long failed = tasks.values().stream().filter(t -> t.state == TaskState.FAILED).count();
        System.out.println("[DAGScheduler] 完成。成功: " + (tasks.size() - failed) + "，失败: " + failed);
        return failed == 0;
    }

    /** DFS三色标记检测环 */
    private boolean hasCycle() {
        Map<String, Integer> color = new HashMap<>(); // 0白 1灰 2黑
        tasks.keySet().forEach(t -> color.put(t, 0));
        for (String task : tasks.keySet())
            if (color.get(task) == 0 && dfsHasCycle(task, color)) return true;
        return false;
    }

    private boolean dfsHasCycle(String node, Map<String, Integer> color) {
        color.put(node, 1); // 灰色：正在访问
        for (String next : graph.get(node)) {
            if (color.get(next) == 1) return true; // 灰→灰=环
            if (color.get(next) == 0 && dfsHasCycle(next, color)) return true;
        }
        color.put(node, 2); // 黑色：完成
        return false;
    }

    // ========== 使用示例 ==========
    public static void main(String[] args) throws InterruptedException {
        DAGTaskScheduler scheduler = new DAGTaskScheduler();

        // 模拟Spark Word Count DAG:
        //   readFile → flatMap → map → reduceByKey → saveResult
        //   readConfig ──────────────→ reduceByKey
        scheduler.addTask("readFile", () -> sleep(100));
        scheduler.addTask("readConfig", () -> sleep(50));
        scheduler.addTask("flatMap", () -> sleep(80));
        scheduler.addTask("map", () -> sleep(60));
        scheduler.addTask("reduceByKey", () -> sleep(200));
        scheduler.addTask("saveResult", () -> sleep(100));

        scheduler.addDependency("readFile", "flatMap");
        scheduler.addDependency("flatMap", "map");
        scheduler.addDependency("map", "reduceByKey");
        scheduler.addDependency("readConfig", "reduceByKey");
        scheduler.addDependency("reduceByKey", "saveResult");

        // readFile和readConfig可并行（入度都为0）
        scheduler.execute(4);
    }

    private static void sleep(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
```

---

## 2.3 Maven依赖解析器（拓扑排序输出编译顺序）

```java
/**
 * 模拟Maven依赖解析:
 * - 每个模块声明自己依赖哪些其他模块
 * - 拓扑排序得到编译顺序
 * - 检测循环依赖
 *
 * 对应Maven源码: ProjectSorter.java
 */
public class MavenDependencyResolver {

    /** 解析编译顺序，返回按依赖序排列的模块名列表 */
    public static List<String> resolveBuildOrder(Map<String, List<String>> dependencies) {
        // 建图 + 计算入度
        Map<String, Integer> inDegree = new HashMap<>();
        Map<String, List<String>> graph = new HashMap<>();

        for (String module : dependencies.keySet()) {
            inDegree.putIfAbsent(module, 0);
            graph.putIfAbsent(module, new ArrayList<>());
            for (String dep : dependencies.get(module)) {
                inDegree.putIfAbsent(dep, 0);
                graph.putIfAbsent(dep, new ArrayList<>());
                graph.get(dep).add(module); // dep → module（dep先编译）
                inDegree.merge(module, 1, Integer::sum);
            }
        }

        // Kahn拓扑排序
        Queue<String> queue = new LinkedList<>();
        for (Map.Entry<String, Integer> e : inDegree.entrySet())
            if (e.getValue() == 0) queue.offer(e.getKey());

        List<String> order = new ArrayList<>();
        while (!queue.isEmpty()) {
            String module = queue.poll();
            order.add(module);
            for (String next : graph.get(module))
                if (inDegree.merge(next, -1, Integer::sum) == 0) queue.offer(next);
        }

        if (order.size() != inDegree.size()) {
            throw new RuntimeException("循环依赖检测！涉及模块: " +
                inDegree.entrySet().stream()
                    .filter(e -> e.getValue() > 0)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.joining(", ")));
        }

        return order;
    }

    public static void main(String[] args) {
        // 模拟多模块Maven项目
        Map<String, List<String>> deps = new LinkedHashMap<>();
        deps.put("common-utils", List.of());
        deps.put("data-model", List.of("common-utils"));
        deps.put("dao-layer", List.of("data-model", "common-utils"));
        deps.put("service-layer", List.of("dao-layer", "data-model"));
        deps.put("web-api", List.of("service-layer"));
        deps.put("admin-api", List.of("service-layer"));

        List<String> buildOrder = resolveBuildOrder(deps);
        System.out.println("编译顺序:");
        for (int i = 0; i < buildOrder.size(); i++)
            System.out.printf("  %d. %s%n", i + 1, buildOrder.get(i));
        // 输出: common-utils → data-model → dao-layer → service-layer → web-api, admin-api
    }
}
```

---

## 2.4 Lamport时间戳与因果序（LC 269 Alien Dictionary扩展）

```java
/**
 * 分布式事件因果排序：从Lamport时间戳推导偏序 → 拓扑排序得到全序
 * 类似LC 269：从部分比较结果推导完整字母顺序
 */
public class LamportCausalOrder {

    static class Event {
        String process;
        int lamportClock;
        String description;

        Event(String process, int clock, String desc) {
            this.process = process;
            this.lamportClock = clock;
            this.description = desc;
        }

        @Override
        public String toString() {
            return process + ":" + lamportClock + "(" + description + ")";
        }
    }

    /**
     * 给定一组事件和因果关系(happens-before)，用拓扑排序输出全序
     */
    public static List<Event> totalOrder(List<Event> events, List<int[]> happensBefore) {
        int n = events.size();
        int[] inDeg = new int[n];
        List<List<Integer>> graph = new ArrayList<>();
        for (int i = 0; i < n; i++) graph.add(new ArrayList<>());

        for (int[] edge : happensBefore) {
            graph.get(edge[0]).add(edge[1]);
            inDeg[edge[1]]++;
        }

        // 优先队列：同层中Lamport时钟小的优先（打破平局）
        PriorityQueue<Integer> pq = new PriorityQueue<>(
            (a, b) -> events.get(a).lamportClock - events.get(b).lamportClock);
        for (int i = 0; i < n; i++)
            if (inDeg[i] == 0) pq.offer(i);

        List<Event> result = new ArrayList<>();
        while (!pq.isEmpty()) {
            int idx = pq.poll();
            result.add(events.get(idx));
            for (int next : graph.get(idx))
                if (--inDeg[next] == 0) pq.offer(next);
        }
        return result;
    }

    public static void main(String[] args) {
        List<Event> events = List.of(
            new Event("P1", 1, "write(x=1)"),
            new Event("P1", 2, "send(msg)"),
            new Event("P2", 1, "write(y=2)"),
            new Event("P2", 3, "recv(msg)"),
            new Event("P2", 4, "read(x)"),
            new Event("P3", 1, "write(z=3)")
        );
        // happens-before: P1:send → P2:recv, 同进程内按顺序
        List<int[]> hb = List.of(
            new int[]{0, 1}, // P1:write → P1:send
            new int[]{1, 3}, // P1:send → P2:recv
            new int[]{2, 3}, // P2:write → P2:recv
            new int[]{3, 4}  // P2:recv → P2:read
        );

        List<Event> ordered = totalOrder(events, hb);
        System.out.println("因果全序:");
        ordered.forEach(e -> System.out.println("  " + e));
    }
}
```
