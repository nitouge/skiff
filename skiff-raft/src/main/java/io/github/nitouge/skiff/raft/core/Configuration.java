package io.github.nitouge.skiff.raft.core;

import io.github.nitouge.skiff.common.NodeId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.ToLongFunction;

/**
 * 不可变的成员配置——投票者集合 + 产生它的 {@code CONFIG} log entry的index（{@code 0} = bootstrap）。支持两种形态：
 *
 * <ul>
 *   <li><b>简单（simple）</b>配置：单一投票者集合 {@code newVoters}（{@code oldVoters} 为空）。单服务器变更只用它
 *       （相邻配置差一个投票者 → 任意多数派必相交 → 安全）。
 *   <li><b>联合（joint，C_{old,new}）</b>配置：同时持有 {@code oldVoters}（Cold）与 {@code newVoters}（Cnew）。
 *       <b>原子多服务器</b>变更经此过渡：joint期间任何quorum须<b>同时</b>是Cold的多数派<b>与</b>Cnew的多数派
 *       （投票、提交、ReadIndex确认皆然）——故Cold与Cnew不会各自独立选出leader/提交，重叠由joint强制保证。
 * </ul>
 *
 * <p>投票者按 {@link NodeId#value()} 排序（确定性）。learner不属于配置（leader在 {@link RaftState} 中单独簿记）。
 */
public final class Configuration {

    /** 空配置：新加入节点收到第一条CONFIG前的初值——不是任何人的voter，绝不竞选。 */
    public static final Configuration EMPTY = new Configuration(List.of(), 0L);

    private final List<NodeId> oldVoters; // joint=Cold；simple=空
    private final List<NodeId> newVoters; // 有效/目标投票者集（simple：唯一集；joint：Cnew）
    private final Set<NodeId> oldSet;
    private final Set<NodeId> newSet;
    private final List<NodeId> allVoters; // 排序后的old∪new（复制目标/拉票范围）
    private final Set<NodeId> allSet;
    private final long index;

    /** 简单配置：单一投票者集合。 */
    public Configuration(Collection<NodeId> voters, long index) {
        this(List.of(), voters, index);
    }

    /** 联合配置：old + new两组投票者（{@code oldVoters} 为空即退化为简单配置）。 */
    public Configuration(Collection<NodeId> oldVoters, Collection<NodeId> newVoters, long index) {
        this.oldVoters = sorted(oldVoters);
        this.newVoters = sorted(newVoters);
        this.oldSet = Set.copyOf(this.oldVoters);
        this.newSet = Set.copyOf(this.newVoters);
        LinkedHashSet<NodeId> all = new LinkedHashSet<>(this.oldVoters);
        all.addAll(this.newVoters);
        this.allVoters = sorted(all);
        this.allSet = Set.copyOf(all);
        this.index = index;
    }

    private static List<NodeId> sorted(Collection<NodeId> in) {
        List<NodeId> s = new ArrayList<>(new LinkedHashSet<>(in));
        s.sort(Comparator.comparing(NodeId::value));
        return List.copyOf(s);
    }

    public boolean isJoint() {
        return !oldVoters.isEmpty();
    }

    /** 有效/目标投票者（simple：该集合；joint：Cnew）。 */
    public List<NodeId> voters() {
        return newVoters;
    }

    public List<NodeId> oldVoters() {
        return oldVoters;
    }

    /** 所有投票者（old∪new，已排序）——复制目标与拉票对象。 */
    public List<NodeId> allVoters() {
        return allVoters;
    }

    /** 是否为投票者（计入复制/计票/可竞选）：joint时在old或new中即算。 */
    public boolean isVoter(NodeId id) {
        return allSet.contains(id);
    }

    public int size() {
        return newVoters.size();
    }

    /** 简单配置的quorum（仅simple用；joint用 {@link #hasVoteAgreement} 等）。 */
    public int quorum() {
        return newVoters.size() / 2 + 1;
    }

    public long index() {
        return index;
    }

    /** 选票是否达成一致：simple=Cnew多数派；joint=Cold多数派<b>且</b>Cnew多数派。 */
    public boolean hasVoteAgreement(Set<NodeId> granted) {
        if (isJoint()) {
            return majorityGranted(oldVoters, granted) && majorityGranted(newVoters, granted);
        }
        return majorityGranted(newVoters, granted);
    }

    /** index {@code n} 是否已被多数派复制：simple=Cnew；joint=两侧。{@code matchOf} 取每个投票者的matchIndex。 */
    public boolean isCommittedAt(long n, ToLongFunction<NodeId> matchOf) {
        if (isJoint()) {
            return majorityMatch(oldVoters, n, matchOf) && majorityMatch(newVoters, n, matchOf);
        }
        return majorityMatch(newVoters, n, matchOf);
    }

    /** 被多数派ack的最高read_context：simple=Cnew第quorum大；joint=两侧各自第quorum大的较小者。 */
    public long confirmedContext(ToLongFunction<NodeId> ackedOf) {
        if (isJoint()) {
            return Math.min(quorumth(oldVoters, ackedOf), quorumth(newVoters, ackedOf));
        }
        return quorumth(newVoters, ackedOf);
    }

    private static boolean majorityGranted(List<NodeId> group, Set<NodeId> granted) {
        if (group.isEmpty()) {
            return false;
        }
        int c = 0;
        for (NodeId v : group) {
            if (granted.contains(v)) {
                c++;
            }
        }
        return c >= group.size() / 2 + 1;
    }

    private static boolean majorityMatch(List<NodeId> group, long n, ToLongFunction<NodeId> matchOf) {
        if (group.isEmpty()) {
            return false;
        }
        int c = 0;
        for (NodeId v : group) {
            if (matchOf.applyAsLong(v) >= n) {
                c++;
            }
        }
        return c >= group.size() / 2 + 1;
    }

    private static long quorumth(List<NodeId> group, ToLongFunction<NodeId> valueOf) {
        if (group.isEmpty()) {
            return 0;
        }
        List<Long> vals = new ArrayList<>(group.size());
        for (NodeId v : group) {
            vals.add(valueOf.applyAsLong(v));
        }
        vals.sort(Comparator.reverseOrder());
        // 降序后取第quorum大的值（0基索引quorum-1）：保证 >= 它的投票者恰好满一个多数派，
        // 即该值是被多数派ack的最高read_context（commit index同理）。
        return vals.get(group.size() / 2 + 1 - 1);
    }

    // ---- 变换 ----------------------------------------------------------------

    /** 简单配置上新增一个voter（单服务器add的提升步）。 */
    public Configuration withVoterAdded(NodeId id, long newIndex) {
        LinkedHashSet<NodeId> next = new LinkedHashSet<>(newVoters);
        next.add(id);
        return new Configuration(next, newIndex);
    }

    /** 简单配置上移除一个voter（单服务器remove）。 */
    public Configuration withVoterRemoved(NodeId id, long newIndex) {
        LinkedHashSet<NodeId> next = new LinkedHashSet<>(newVoters);
        next.remove(id);
        return new Configuration(next, newIndex);
    }

    /** 进入联合配置：以当前有效投票者为Cold、{@code targetVoters} 为Cnew（原子多服务器变更第一步）。 */
    public Configuration enterJoint(Collection<NodeId> targetVoters, long newIndex) {
        return new Configuration(newVoters, targetVoters, newIndex);
    }

    /** 从联合配置过渡到最终的Cnew简单配置（joint提交后追加）。 */
    public Configuration leaveJoint(long newIndex) {
        return new Configuration(newVoters, newIndex);
    }

    @Override
    public String toString() {
        return isJoint()
                ? "Configuration{joint old=" + oldVoters + " new=" + newVoters + ", index=" + index + "}"
                : "Configuration{voters=" + newVoters + ", index=" + index + "}";
    }
}
