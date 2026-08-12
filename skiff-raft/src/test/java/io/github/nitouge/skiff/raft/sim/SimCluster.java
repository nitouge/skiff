package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * 确定性的in-JVM Raft集群测试装置：所有节点共享一个虚拟 {@link SimulatedClock} + 一个把执行体塌缩到
 * driver线程的 {@link SimScheduler} + 一个in-JVM {@link SimTransport}。测试通过推进虚拟时间、泵送消息、
 * 并调用 {@link #assertInvariants()} 来驱动与校验。
 *
 * <p>相同seed → 逐字节一致的history（{@link RaftNode#stateDigest()}）。
 */
public final class SimCluster implements AutoCloseable {

    private final SimulatedClock clock;
    private final SimScheduler scheduler;
    private final SimNetwork network;
    private final Map<NodeId, RaftNode> nodes = new LinkedHashMap<>();

    /**
     * 每节点的<b>持久化存储</b>（log/meta/sm实例 + bootstrap配置）：crash/restart重用以模拟“崩溃丢失易失态、
     * 保留已落盘态”——重建RaftNode（新RaftState）时复用这些实例，lastApplied由sm恢复。
     */
    private record NodeStores(InMemoryRaftMeta meta, InMemoryRaftLog log, InMemoryKvStateMachine sm,
                              ClusterConfig bootstrap) {

    }

    private final Map<NodeId, NodeStores> stores = new LinkedHashMap<>();
    private final long seed;
    private final RaftTiming timing;
    private final Map<NodeId, Endpoint> endpoints = new LinkedHashMap<>(); // 所有已分配端点（含后加入节点）
    private int nextPort = 7001;
    private int seedCounter; // 每个节点一个递增偏移 → 错开选举超时（确定性；restart亦递增）

    private SimCluster(long seed, RaftTiming timing, List<String> ids) {
        this.seed = seed;
        this.timing = timing;

        List<String> sorted = new ArrayList<>(ids);
        sorted.sort(String::compareTo); // 排序的peer集合（确定性）
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        for (String id : sorted) {
            Endpoint ep = new Endpoint("127.0.0.1", nextPort++);
            peers.put(NodeId.of(id), ep);
            endpoints.put(NodeId.of(id), ep);
        }
        ClusterConfig cluster = new ClusterConfig(peers); // 初始集群的bootstrap配置（所有初始节点共享）

        this.clock = new SimulatedClock(0);
        this.scheduler = new SimScheduler(clock);
        this.network = new SimNetwork(scheduler, seed * 0x5DEECE66DL + 0xBL); // 故障注入用独立播种（确定性）

        for (String id : sorted) {
            spawn(NodeId.of(id), cluster);
        }
    }

    /** 新建一个节点（含全新存储），注册进网络（不自动start——初始节点由 {@link #start()} 统一启动）。 */
    private RaftNode spawn(NodeId nodeId, ClusterConfig cluster) {
        InMemoryRaftMeta meta = new InMemoryRaftMeta();
        NodeStores st = new NodeStores(meta, new InMemoryRaftLog(meta), new InMemoryKvStateMachine(), cluster);
        stores.put(nodeId, st);
        return instantiate(nodeId, st);
    }

    /** 用给定存储实例化一个RaftNode（新建或restart共用；新RaftState=易失态，log/meta/sm重用=已落盘态）。 */
    private RaftNode instantiate(NodeId nodeId, NodeStores st) {
        RaftNode node = new RaftNode(
                nodeId,
                st.bootstrap,
                st.log,
                st.meta,
                st.sm,
                new SimTransport(network, nodeId),
                scheduler,
                clock,
                timing,
                seed + (seedCounter++)); // 每实例不同seed → 错开选举超时
        nodes.put(nodeId, node);
        network.register(nodeId, node);
        return node;
    }

    // ---- crash/restart/故障注入（折磨测试）-----------------------------

    /** 设置按消息故障注入（drop/duplicate/delay）。在折磨循环中切换强度。 */
    public void setFaults(double dropProb, double duplicateProb, Duration maxDelay) {
        network.setFaults(new SimNetwork.Faults(dropProb, duplicateProb, maxDelay.toNanos()));
    }

    /** 清除按消息故障注入。 */
    public void clearFaults() {
        network.setFaults(SimNetwork.Faults.NONE);
    }

    /**
     * 崩溃一个节点：取消其定时器使其彻底停止执行、从网络摘除（收发全丢）、从活节点表移除。其<b>持久化存储</b>
     * （log/meta/sm实例）保留，易失态（commitIndex/lastApplied之上的部分、role、in-flight future）丢失——
     * 在driver静默时调用（advance之间），故无残留就绪任务。
     */
    public void crash(String id) {
        NodeId nodeId = NodeId.of(id);
        RaftNode node = nodes.remove(nodeId);
        if (node == null) {
            return; // 已宕机
        }
        node.stop(); // 取消该节点全部定时器句柄（driver静默时调用 → 无残留任务、不再re-arm）
        network.disconnect(nodeId);
    }

    /** 重启一个已崩溃的节点：用保留的存储重建RaftNode（易失态从sm.lastApplied恢复），恢复网络可达并start。 */
    public void restart(String id) {
        NodeId nodeId = NodeId.of(id);
        if (nodes.containsKey(nodeId)) {
            return; // 未崩溃
        }
        NodeStores st = stores.get(nodeId);
        if (st == null) {
            throw new IllegalArgumentException("unknown node: " + id);
        }
        network.reconnect(nodeId);
        RaftNode node = instantiate(nodeId, st);
        node.start();
        scheduler.drainReady();
    }

    public boolean isDown(String id) {
        return !nodes.containsKey(NodeId.of(id));
    }

    /** 当前在线（未崩溃）节点id（确定性顺序）。 */
    public List<String> liveNodeIds() {
        List<String> ids = new ArrayList<>();
        for (NodeId n : nodes.keySet()) {
            ids.add(n.value());
        }
        return ids;
    }

    /** 所有曾存在过的节点id（含当前已崩溃的；确定性顺序）。 */
    public List<String> allNodeIds() {
        List<String> ids = new ArrayList<>();
        for (NodeId n : stores.keySet()) {
            ids.add(n.value());
        }
        return ids;
    }

    /**
     * 加入一个<b>新服务器</b>（成员变更测试用）：以当前集群成员为bootstrap配置、但<b>不含自身</b>构造——
     * 因此它启动后是一个非投票者（不在自己的配置里），绝不竞选，只等待leader把它作为learner追赶并经CONFIG entry提升为voter。
     * 已注册进 {@link SimNetwork} 并start，随后由测试调用 {@code leader.addServer(id)}。
     */
    public RaftNode addNode(String id) {
        NodeId nodeId = NodeId.of(id);
        if (nodes.containsKey(nodeId)) {
            throw new IllegalArgumentException("node already exists: " + id);
        }
        // bootstrap = 当前已存在的节点（不含新节点自身）→ 新节点是非投票者，等待被加入。
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>(endpoints);
        ClusterConfig cluster = new ClusterConfig(peers);
        endpoints.put(nodeId, new Endpoint("127.0.0.1", nextPort++)); // 为该新节点分配端点（sim中仅占位）
        RaftNode node = spawn(nodeId, cluster);
        node.start();
        scheduler.drainReady();
        return node;
    }

    public static SimCluster of(long seed, RaftTiming timing, String... ids) {
        return new SimCluster(seed, timing, List.of(ids));
    }

    public static SimCluster singleNode(long seed) {
        return of(seed, RaftTiming.defaults(), "n1");
    }

    /** 启动所有节点并把就绪任务跑空。 */
    public void start() {
        nodes.values().forEach(RaftNode::start);
        scheduler.drainReady();
    }

    /** 把所有就绪任务跑空（不推进时间）。 */
    public void drain() {
        scheduler.drainReady();
    }

    /** 推进虚拟时间 {@code duration}，沿途触发到期的定时任务。 */
    public void advance(Duration duration) {
        scheduler.runUntil(clock.nowNanos() + duration.toNanos());
    }

    /**
     * 逐个触发定时任务直到出现一个leader或耗尽 {@code max} 时间预算；返回此刻的虚拟时间（纳秒）。
     * 该返回值依赖 seed（选举超时随机），因此可用于证明seed影响计时。
     */
    public long advanceUntilLeader(Duration max) {
        long cap = clock.nowNanos() + max.toNanos();
        while (leader() == null && scheduler.runNextTimer(cap)) {
            // 继续触发下一个定时任务
        }
        return clock.nowNanos();
    }

    /** 切断 {@code groupA} 与 {@code groupB} 两组节点之间的双向链路（故障注入）。 */
    public void partition(java.util.List<String> groupA, java.util.List<String> groupB) {
        network.partition(toIds(groupA), toIds(groupB));
    }

    /** 复原所有被切断的链路。 */
    public void heal() {
        network.heal();
    }

    private static java.util.Set<NodeId> toIds(java.util.List<String> ids) {
        Set<NodeId> set = new LinkedHashSet<>();
        for (String id : ids) {
            set.add(NodeId.of(id));
        }
        return set;
    }

    /** 当前处于LEADER角色的节点数（用于断言“恰好一个leader”）。 */
    public long leaderCount() {
        return nodes.values().stream().filter(n -> n.role() == Role.LEADER).count();
    }

    public RaftNode node(String id) {
        RaftNode n = nodes.get(NodeId.of(id));
        if (n == null) {
            throw new IllegalArgumentException("unknown node: " + id);
        }
        return n;
    }

    /** 当前leader（取term最高者）；无leader返回null。 */
    public NodeId leader() {
        NodeId best = null;
        long bestTerm = -1;
        for (RaftNode n : nodes.values()) {
            if (n.role() == Role.LEADER && n.currentTerm() > bestTerm) {
                bestTerm = n.currentTerm();
                best = n.id();
            }
        }
        return best;
    }

    /** 向某节点propose并把就绪任务跑空；future在commit+apply后完成（单节点为同步）。 */
    public CompletableFuture<Long> propose(String id, byte[] command) {
        CompletableFuture<Long> f = node(id).propose(command);
        scheduler.drainReady();
        return f;
    }

    public long nowNanos() {
        return clock.nowNanos();
    }

    /** 某节点状态机的已排序摘要（用于跨节点收敛断言）。仅在线节点可用。 */
    public String smDigest(String id) {
        return ((InMemoryKvStateMachine) node(id).stateMachine()).digest();
    }

    /** 一个节点的可观测快照（用于失败转储）；crash节点标记为DOWN。 */
    public record NodeSnapshot(
            String id, boolean down, String role, long term, long commit, long applied,
            long firstLog, long lastLog, List<String> voters, String smDigest) {
    }

    /** 全体节点（含已crash）的快照，确定性顺序。 */
    public List<NodeSnapshot> snapshot() {
        List<NodeSnapshot> out = new ArrayList<>();
        for (String id : allNodeIds()) {
            RaftNode n = nodes.get(NodeId.of(id));
            if (n == null) {
                out.add(new NodeSnapshot(id, true, "DOWN", 0, 0, 0, 0, 0, List.of(), ""));
            } else {
                List<String> voters = new ArrayList<>();
                for (NodeId v : n.currentVoters()) {
                    voters.add(v.value());
                }
                out.add(new NodeSnapshot(
                        id, false, n.role().toString(), n.currentTerm(), n.commitIndex(),
                        n.lastApplied(), n.firstLogIndex(), n.lastLogIndex(), voters,
                        ((InMemoryKvStateMachine) n.stateMachine()).digest()));
            }
        }
        return out;
    }

    /** 一致性不变量：选举安全、索引单调、以及跨节点的“已提交entry一致”（State Machine Safety）。 */
    public void assertInvariants() {
        Map<Long, NodeId> leaderByTerm = new HashMap<>();
        Map<Long, Long> committedTermByIndex = new HashMap<>(); // index -> term（已提交）
        for (RaftNode n : nodes.values()) {
            // 选举安全：每个 term 至多一个 leader。
            if (n.role() == Role.LEADER) {
                NodeId prev = leaderByTerm.put(n.currentTerm(), n.id());
                if (prev != null) {
                    throw new AssertionError("two leaders in term " + n.currentTerm() + ": " + prev + ", " + n.id());
                }
            }
            // 索引单调：applied ≤ commit ≤ lastLogIndex。
            if (n.lastApplied() > n.commitIndex()) {
                throw new AssertionError(n.id() + ": lastApplied > commitIndex");
            }
            if (n.commitIndex() > n.lastLogIndex()) {
                throw new AssertionError(n.id() + ": commitIndex > lastLogIndex");
            }
            // State Machine Safety：任意两个节点在同一index上的“已提交”entry必须term一致
            //（Log Matching 下，(index,term) 唯一决定entry内容）。
            for (long i = Math.max(1, n.firstLogIndex()); i <= n.commitIndex(); i++) {
                long term = n.logTermAt(i);
                Long seen = committedTermByIndex.putIfAbsent(i, term);
                if (seen != null && seen != term) {
                    throw new AssertionError("committed entry disagreement at index " + i + ": term " + seen + " vs " + term + " (node " + n.id() + ")");
                }
            }
        }
    }

    @Override
    public void close() {
        nodes.values().forEach(RaftNode::stop);
    }
}
