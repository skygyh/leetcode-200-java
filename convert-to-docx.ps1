# ============================================================
# LeetCode 200题 Markdown → DOCX/PDF 转换脚本
# 依赖：pandoc (winget install JohnMacFarlane.Pandoc)
# ============================================================

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $MyInvocation.MyCommand.Path

# 检查 pandoc
if (-not (Get-Command pandoc -ErrorAction SilentlyContinue)) {
    Write-Host "[ERROR] pandoc 未安装，请运行: winget install JohnMacFarlane.Pandoc" -ForegroundColor Red
    exit 1
}

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "  LeetCode 200题 文档生成工具" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan

# 版本A：合并所有章节为一个DOCX
Write-Host "`n[1/3] 生成版本A: Java高级工程师LeetCode200题详解.docx ..." -ForegroundColor Yellow

$versionAFiles = @(
    "$root\VersionA\01-数组与双指针.md",
    "$root\VersionA\02-字符串与滑动窗口.md",
    "$root\VersionA\03-链表.md",
    "$root\VersionA\04-栈与队列.md",
    "$root\VersionA\05-哈希表与设计.md",
    "$root\VersionA\06-二分查找.md",
    "$root\VersionA\07-二叉树.md",
    "$root\VersionA\08-图论.md",
    "$root\VersionA\09-堆与优先队列.md",
    "$root\VersionA\10-动态规划.md",
    "$root\VersionA\11-回溯算法.md",
    "$root\VersionA\12-贪心算法.md",
    "$root\VersionA\13-高级数据结构与数学.md"
)

$outputA = "$root\Java高级工程师LeetCode200题详解.docx"
pandoc $versionAFiles -o $outputA --toc --toc-depth=2 `
    -V geometry:margin=1in `
    -V fontsize=11pt `
    -V mainfont="Microsoft YaHei" `
    --highlight-style=tango `
    --metadata title="Java高级工程师 LeetCode 200题详解" `
    --metadata author="Auto-Generated"

if (Test-Path $outputA) {
    $sizeA = [math]::Round((Get-Item $outputA).Length / 1MB, 2)
    Write-Host "  ✓ 已生成: $outputA ($sizeA MB)" -ForegroundColor Green
} else {
    Write-Host "  ✗ 生成失败" -ForegroundColor Red
}

# 版本B：算法到系统映射手册（含完整Java实现）
Write-Host "`n[2/3] 生成版本B: 算法到系统映射手册.docx ..." -ForegroundColor Yellow

$versionBFiles = @(
    "$root\VersionB\算法到系统映射手册.md",
    "$root\VersionB\01-缓存与淘汰策略.md",
    "$root\VersionB\02-拓扑排序与DAG调度.md",
    "$root\VersionB\03-最短路径与网络路由.md",
    "$root\VersionB\04-并查集与集群管理.md",
    "$root\VersionB\05-堆与优先队列.md",
    "$root\VersionB\06-Trie与搜索路由.md",
    "$root\VersionB\07-线段树与实时聚合.md",
    "$root\VersionB\08-BFS选举与分布式快照.md",
    "$root\VersionB\09-K路归并与LSM-Tree.md",
    "$root\VersionB\10-一致性哈希与分布式.md",
    "$root\VersionB\11-状态机DP与滑动窗口与二分查找.md"
)

$outputB = "$root\算法到系统映射手册.docx"
pandoc $versionBFiles -o $outputB --toc --toc-depth=2 `
    -V geometry:margin=1in `
    -V fontsize=11pt `
    -V mainfont="Microsoft YaHei" `
    --highlight-style=tango `
    --metadata title="算法 → 中间件源码 → 分布式系统 学习手册" `
    --metadata author="Auto-Generated"

if (Test-Path $outputB) {
    $sizeB = [math]::Round((Get-Item $outputB).Length / 1MB, 2)
    Write-Host "  ✓ 已生成: $outputB ($sizeB MB)" -ForegroundColor Green
} else {
    Write-Host "  ✗ 生成失败" -ForegroundColor Red
}

# 统计信息
Write-Host "`n[3/3] 统计信息 ..." -ForegroundColor Yellow

$totalLines = 0
$totalProblems = 0
Get-ChildItem "$root\VersionA\*.md" | ForEach-Object {
    $lines = (Get-Content $_.FullName).Count
    $problems = (Select-String -Path $_.FullName -Pattern "^## \d+" -AllMatches).Matches.Count
    $totalLines += $lines
    $totalProblems += $problems
    Write-Host "  $($_.Name): $lines 行, $problems 题"
}

Write-Host "`n========================================" -ForegroundColor Cyan
Write-Host "  总计: $totalProblems 题, $totalLines 行 Markdown" -ForegroundColor Cyan
Write-Host "  输出: " -ForegroundColor Cyan
Write-Host "    版本A: $outputA" -ForegroundColor White
Write-Host "    版本B: $outputB" -ForegroundColor White
Write-Host "========================================" -ForegroundColor Cyan

Write-Host "`n提示: 如需生成PDF，请安装LaTeX引擎并使用:" -ForegroundColor DarkGray
Write-Host "  pandoc ... -o output.pdf --pdf-engine=xelatex" -ForegroundColor DarkGray
