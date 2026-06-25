# 第6章 Trie与搜索路由

> LC 208/211/212 → IP最长前缀匹配 → 搜索自动补全 → HTTP路由

---

## 6.1 标准Trie（LC 208 原题实现）

```java
public class Trie {

    private Trie[] children = new Trie[26];
    private boolean isEnd = false;

    public void insert(String word) {
        Trie node = this;
        for (char c : word.toCharArray()) {
            int idx = c - 'a';
            if (node.children[idx] == null) node.children[idx] = new Trie();
            node = node.children[idx];
        }
        node.isEnd = true;
    }

    public boolean search(String word) {
        Trie node = searchPrefix(word);
        return node != null && node.isEnd;
    }

    public boolean startsWith(String prefix) {
        return searchPrefix(prefix) != null;
    }

    private Trie searchPrefix(String prefix) {
        Trie node = this;
        for (char c : prefix.toCharArray()) {
            int idx = c - 'a';
            if (node.children[idx] == null) return null;
            node = node.children[idx];
        }
        return node;
    }
}
```

---

## 6.2 IP路由最长前缀匹配（Longest Prefix Match）

```java
import java.util.*;

/**
 * 模拟Linux内核路由表的最长前缀匹配(LPM)
 * 对应内核: net/ipv4/fib_trie.c (Radix Tree / 压缩Trie)
 *
 * 将IP地址转为二进制，用Trie逐位匹配
 * 最长匹配的前缀即为最精确的路由
 */
public class IPRoutingTable {

    static class TrieNode {
        TrieNode[] children = new TrieNode[2]; // 0/1
        String nextHop;      // 非null表示此处是一个路由条目
        int prefixLength;
        String network;
    }

    private final TrieNode root = new TrieNode();

    /**
     * 添加路由条目
     * @param network  网络地址 如 "192.168.1.0"
     * @param prefix   前缀长度 如 24
     * @param nextHop  下一跳 如 "10.0.0.1"
     */
    public void addRoute(String network, int prefix, String nextHop) {
        int ip = ipToInt(network);
        TrieNode node = root;
        for (int i = 31; i >= 32 - prefix; i--) {
            int bit = (ip >> i) & 1;
            if (node.children[bit] == null) node.children[bit] = new TrieNode();
            node = node.children[bit];
        }
        node.nextHop = nextHop;
        node.prefixLength = prefix;
        node.network = network + "/" + prefix;
    }

    /**
     * 查找最长前缀匹配的路由
     * 逐位走Trie，记录途中最后一个有效路由条目
     */
    public String lookup(String destIP) {
        int ip = ipToInt(destIP);
        TrieNode node = root;
        String bestMatch = null;
        String bestNetwork = null;

        for (int i = 31; i >= 0; i--) {
            if (node == null) break;
            if (node.nextHop != null) {
                bestMatch = node.nextHop;
                bestNetwork = node.network;
            }
            int bit = (ip >> i) & 1;
            node = node.children[bit];
        }
        // 检查最后一个节点
        if (node != null && node.nextHop != null) {
            bestMatch = node.nextHop;
            bestNetwork = node.network;
        }

        if (bestMatch != null) {
            System.out.printf("  %s → matched %s → nextHop %s%n", destIP, bestNetwork, bestMatch);
        }
        return bestMatch;
    }

    private int ipToInt(String ip) {
        String[] parts = ip.split("\\.");
        return (Integer.parseInt(parts[0]) << 24) |
               (Integer.parseInt(parts[1]) << 16) |
               (Integer.parseInt(parts[2]) << 8) |
                Integer.parseInt(parts[3]);
    }

    public static void main(String[] args) {
        IPRoutingTable rt = new IPRoutingTable();

        // 模拟路由表
        rt.addRoute("0.0.0.0", 0, "10.0.0.1");        // 默认路由
        rt.addRoute("192.168.0.0", 16, "10.0.0.2");    // 192.168.x.x网段
        rt.addRoute("192.168.1.0", 24, "10.0.0.3");    // 更精确: 192.168.1.x
        rt.addRoute("192.168.1.128", 25, "10.0.0.4");  // 最精确: 192.168.1.128-255
        rt.addRoute("10.0.0.0", 8, "10.0.0.5");

        System.out.println("路由查找（最长前缀匹配）:");
        rt.lookup("192.168.1.200");  // → /25 匹配 → 10.0.0.4
        rt.lookup("192.168.1.50");   // → /24 匹配 → 10.0.0.3
        rt.lookup("192.168.2.1");    // → /16 匹配 → 10.0.0.2
        rt.lookup("8.8.8.8");        // → /0 默认路由 → 10.0.0.1
    }
}
```

---

## 6.3 搜索自动补全引擎

```java
import java.util.*;

/**
 * 搜索引擎自动补全（Autocomplete）
 * 对应: Elasticsearch Completion Suggester
 *
 * Trie存储所有搜索词 + 热度权重
 * 输入前缀 → 找到Trie子树 → DFS收集所有完整词 → 按热度排序TopK
 */
public class AutocompleteEngine {

    static class TrieNode {
        Map<Character, TrieNode> children = new HashMap<>();
        boolean isEnd = false;
        String word = null;
        int hotScore = 0; // 搜索热度
    }

    private final TrieNode root = new TrieNode();

    /** 插入搜索词（支持更新热度） */
    public void index(String word, int hotScore) {
        TrieNode node = root;
        for (char c : word.toCharArray()) {
            node = node.children.computeIfAbsent(c, k -> new TrieNode());
        }
        node.isEnd = true;
        node.word = word;
        node.hotScore += hotScore;
    }

    /** 搜索建议：返回以prefix开头的TopK热门词 */
    public List<String> suggest(String prefix, int k) {
        TrieNode node = root;
        for (char c : prefix.toCharArray()) {
            node = node.children.get(c);
            if (node == null) return Collections.emptyList();
        }

        // 最小堆维护TopK
        PriorityQueue<TrieNode> minHeap = new PriorityQueue<>(
            Comparator.comparingInt(a -> a.hotScore));

        // DFS收集所有完整词
        collectWords(node, minHeap, k);

        List<String> result = new ArrayList<>();
        while (!minHeap.isEmpty()) result.add(0, minHeap.poll().word);
        return result;
    }

    private void collectWords(TrieNode node, PriorityQueue<TrieNode> heap, int k) {
        if (node == null) return;
        if (node.isEnd) {
            heap.offer(node);
            if (heap.size() > k) heap.poll();
        }
        for (TrieNode child : node.children.values()) {
            collectWords(child, heap, k);
        }
    }

    /** 用户搜索时增加热度 */
    public void recordSearch(String word) {
        index(word, 1);
    }

    public static void main(String[] args) {
        AutocompleteEngine engine = new AutocompleteEngine();

        // 模拟搜索引擎索引
        engine.index("java hashmap", 1500);
        engine.index("java concurrenthashmap", 800);
        engine.index("java stream", 1200);
        engine.index("java spring boot", 2000);
        engine.index("java spring cloud", 900);
        engine.index("java spring mvc", 600);
        engine.index("javascript", 3000);
        engine.index("java virtual machine", 500);
        engine.index("java garbage collection", 700);
        engine.index("java leetcode", 1100);

        System.out.println("输入 'java s' 的建议:");
        engine.suggest("java s", 3).forEach(s -> System.out.println("  → " + s));

        System.out.println("\n输入 'java' 的建议:");
        engine.suggest("java", 5).forEach(s -> System.out.println("  → " + s));
    }
}
```

---

## 6.4 HTTP路由匹配器（RESTful API路由）

```java
import java.util.*;

/**
 * HTTP路由匹配器（类似Spring MVC / Gin框架）
 * 支持: 静态路径、参数路径(:id)、通配符(*)
 *
 * 底层用Trie按路径段分层匹配
 */
public class HttpRouter {

    static class RouteNode {
        Map<String, RouteNode> children = new HashMap<>();  // 精确匹配
        RouteNode paramChild = null;    // :param 参数匹配
        RouteNode wildcardChild = null; // * 通配符匹配
        String paramName = null;
        String handler = null;          // 路由处理器名称
    }

    private final RouteNode root = new RouteNode();

    /** 注册路由 */
    public void addRoute(String method, String path, String handler) {
        String key = method + ":" + path;
        RouteNode node = root;
        String[] segments = path.split("/");
        for (String seg : segments) {
            if (seg.isEmpty()) continue;
            if (seg.startsWith(":")) {
                if (node.paramChild == null) {
                    node.paramChild = new RouteNode();
                    node.paramChild.paramName = seg.substring(1);
                }
                node = node.paramChild;
            } else if (seg.equals("*")) {
                if (node.wildcardChild == null) node.wildcardChild = new RouteNode();
                node = node.wildcardChild;
                break; // 通配符匹配剩余所有
            } else {
                node = node.children.computeIfAbsent(seg, k -> new RouteNode());
            }
        }
        node.handler = handler;
    }

    /** 匹配路由，返回[handler, 参数Map] */
    public Map.Entry<String, Map<String, String>> match(String method, String path) {
        Map<String, String> params = new LinkedHashMap<>();
        RouteNode node = root;
        String[] segments = path.split("/");

        for (String seg : segments) {
            if (seg.isEmpty()) continue;

            // 优先级: 精确匹配 > 参数匹配 > 通配符
            if (node.children.containsKey(seg)) {
                node = node.children.get(seg);
            } else if (node.paramChild != null) {
                params.put(node.paramChild.paramName, seg);
                node = node.paramChild;
            } else if (node.wildcardChild != null) {
                node = node.wildcardChild;
                break;
            } else {
                return null; // 404
            }
        }

        if (node.handler == null) return null;
        return Map.entry(node.handler, params);
    }

    public static void main(String[] args) {
        HttpRouter router = new HttpRouter();

        router.addRoute("GET", "/api/users", "UserController.list");
        router.addRoute("GET", "/api/users/:id", "UserController.getById");
        router.addRoute("POST", "/api/users", "UserController.create");
        router.addRoute("GET", "/api/users/:id/orders", "OrderController.listByUser");
        router.addRoute("GET", "/api/users/:id/orders/:orderId", "OrderController.getDetail");
        router.addRoute("GET", "/static/*", "StaticFileHandler.serve");

        String[][] tests = {
            {"GET", "/api/users"},
            {"GET", "/api/users/42"},
            {"GET", "/api/users/42/orders"},
            {"GET", "/api/users/42/orders/1001"},
            {"GET", "/static/css/style.css"},
            {"GET", "/api/notfound"},
        };

        for (String[] test : tests) {
            var result = router.match(test[0], test[1]);
            if (result != null) {
                System.out.printf("%-6s %-35s → %s  params=%s%n",
                    test[0], test[1], result.getKey(), result.getValue());
            } else {
                System.out.printf("%-6s %-35s → 404 Not Found%n", test[0], test[1]);
            }
        }
    }
}
```
