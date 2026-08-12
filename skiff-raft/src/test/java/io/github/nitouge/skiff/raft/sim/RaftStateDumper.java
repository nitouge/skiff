package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.testkit.LinearizabilityChecker.Op;
import java.util.List;

/**
 * 失败诊断转储器：把一次（可由seed复现的）折磨运行的<b>集群末态</b>与<b>事件时间线</b>渲染为可读文本。
 * 折磨测试在断言失败时调用它，配合“可复现的seed”即可离线重放并定位问题。
 */
final class RaftStateDumper {

    private RaftStateDumper() {}

    /** 集群末态：每个节点的role/term/commit/applied/log边界/voters/状态机摘要（crash节点标DOWN）。 */
    static String dumpCluster(SimCluster cluster) {
        StringBuilder sb = new StringBuilder("=== cluster state ===\n");
        for (SimCluster.NodeSnapshot s : cluster.snapshot()) {
            if (s.down()) {
                sb.append(String.format("  %-4s DOWN%n", s.id()));
                continue;
            }
            sb.append(String.format(
                    "  %-4s %-9s term=%d commit=%d applied=%d log=[%d..%d] voters=%s sm=%s%n",
                    s.id(), s.role(), s.term(), s.commit(), s.applied(),
                    s.firstLog(), s.lastLog(), s.voters(), truncate(s.smDigest())));
        }
        return sb.toString();
    }

    /** 事件时间线（nemesis注入动作，按发生顺序）。 */
    static String dumpTimeline(List<String> events) {
        StringBuilder sb = new StringBuilder("=== nemesis timeline ===\n");
        for (String e : events) {
            sb.append("  ").append(e).append('\n');
        }
        return sb.toString();
    }

    /**
     * 客户端历史时间线（每个操作一行：进程/类型/key/值/[call..return]，return=∞表示不确定写）。
     * 仅在历史不太长时打印全部，否则截断尾部以免淹没输出。
     */
    static String dumpHistory(List<Op> history) {
        StringBuilder sb = new StringBuilder("=== client history (" + history.size() + " ops) ===\n");
        int limit = Math.min(history.size(), 200);
        for (int i = 0; i < limit; i++) {
            Op o = history.get(i);
            String ret = o.returnTime() == SimChaos.AMBIGUOUS ? "INF" : Long.toString(o.returnTime());
            sb.append(
                    String.format(
                            "  %-4s %-5s %s=%s [%d..%s]%n",
                            o.process(), o.type(), o.key(), o.value(), o.callTime(), ret));
        }
        if (history.size() > limit) {
            sb.append("  ... (").append(history.size() - limit).append(" more)\n");
        }
        return sb.toString();
    }

    /** 组合转储：标题 + seed + 集群末态 + nemesis时间线 + 客户端历史。 */
    static String dump(String title, long seed, SimCluster cluster, List<Op> history, List<String> events) {
        return "\n##### " + title + " (seed=" + seed + ") #####\n"
                + dumpCluster(cluster)
                + dumpTimeline(events)
                + dumpHistory(history);
    }

    private static String truncate(String s) {
        return s.length() <= 80 ? s : s.substring(0, 77) + "...";
    }
}
