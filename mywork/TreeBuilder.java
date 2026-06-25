import java.util.LinkedList;
import java.util.Queue;
import java.util.HashMap;
import java.util.Map;
import java.util.ArrayList;
import java.util.List;

class TreeNode {
    int val;
    TreeNode left;
    TreeNode right;
    TreeNode(int val) {
        this.val = val;
    }
}

// ========== 补充缺失的 Solution 类 ==========
class Solution {
    public int pathSum(TreeNode root, int targetSum) {
        Map<Long, Integer> prefixSumCount = new HashMap<>();
        prefixSumCount.put(0L, 1);
        return dfs(root, 0L, targetSum, prefixSumCount);
    }

    private int dfs(TreeNode node, long currentSum,
                    int targetSum, Map<Long, Integer> prefixSumCount) {
        if (node == null) return 0;

        // 1. 更新从根到当前节点的路径和
        currentSum += node.val;

        // 2. 查找满足条件的前缀和数量
        int count = prefixSumCount.getOrDefault(
                        currentSum - targetSum, 0);

        // 3. 将当前路径和加入 map
        prefixSumCount.put(currentSum,
            prefixSumCount.getOrDefault(currentSum, 0) + 1);

        // 4. 递归左右子树
        count += dfs(node.left, currentSum, targetSum, prefixSumCount);
        count += dfs(node.right, currentSum, targetSum, prefixSumCount);

        // 5. 回溯：移除当前路径和，防止影响其他分支
        prefixSumCount.put(currentSum,
            prefixSumCount.get(currentSum) - 1);

        return count;
    }
}
// ============================================

public class TreeBuilder {
    public static TreeNode buildTree(Integer[] arr) {
        if (arr == null || arr.length == 0 || arr[0] == null) {
            return null;
        }
        TreeNode root = new TreeNode(arr[0]);
        Queue<TreeNode> queue = new LinkedList<>();
        queue.offer(root);
        int i = 1;
        while (!queue.isEmpty() && i < arr.length) {
            TreeNode current = queue.poll();
            if (i < arr.length && arr[i] != null) {
                current.left = new TreeNode(arr[i]);
                queue.offer(current.left);
            }
            i++;
            if (i < arr.length && arr[i] != null) {
                current.right = new TreeNode(arr[i]);
                queue.offer(current.right);
            }
            i++;
        }
        return root;
    }

    public static List<String> toLeetCodeFormat(TreeNode root) {
    	List<String> result = new ArrayList<>();
    	if (root == null) return result;

    	Queue<TreeNode> queue = new LinkedList<>();
    	queue.offer(root);

    	while (!queue.isEmpty()) {
        	TreeNode node = queue.poll();
        	if (node != null) {
        	    result.add(String.valueOf(node.val));
           	 	queue.offer(node.left);   // 可能为 null
            		queue.offer(node.right);  // 可能为 null
        	} else {
           	 result.add("null");
        }
    }

    // 去除末尾多余的 null
    while (result.get(result.size() - 1).equals("null")) {
        result.remove(result.size() - 1);
    }

    return result;
}
    public static void printInOrder(TreeNode node) {
    	if (node == null) return;
    	printInOrder(node.left);
    	System.out.print(node.val + " ");
    	printInOrder(node.right);
    }

    public static void main(String[] args) {
        Integer[] arr = {10, 5, -3, 3, 2, null, 11, 3, -2, null, 1};
        TreeNode root = buildTree(arr);
        //printInOrder(root);
	
        List<String> treeList = toLeetCodeFormat(root);

	for (String item : treeList) {
		System.out.print(item + " ");
	}

        Solution solution = new Solution();
        int result = solution.pathSum(root, 8);
        System.out.println("路径数量: " + result); // 输出: 3
    }
}
