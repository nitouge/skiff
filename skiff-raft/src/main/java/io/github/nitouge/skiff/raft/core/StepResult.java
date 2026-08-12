package io.github.nitouge.skiff.raft.core;

import com.google.protobuf.Message;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftNode;

import java.util.ArrayList;
import java.util.List;

/**
 * {@link RaftCore} 一次状态转换所产生的副作用描述，交由 {@link RaftNode} 执行——这是“纯核心 + 副作用
 * 节点”拆分的载体。core自身只做状态转换与持久化，不碰网络/计时器/future。
 *
 * <p>单节点只会用到计时器；{@link #sends} 在引入多节点后才非空。
 */
public final class StepResult {

    public enum RpcKind {
        REQUEST_VOTE,
        APPEND_ENTRIES,
        INSTALL_SNAPSHOT
    }

    public enum TimerType {
        ELECTION,
        HEARTBEAT,
        TRANSFER // leadership transfer 的放弃超时：超时未完成则取消转移、恢复propose
    }

    /** 一条待发送的出站RPC请求。 */
    public record OutboundRpc(NodeId target, RpcKind kind, Message request) {
    }

    /** 设置或取消一个计时器。 */
    public record TimerAction(TimerType type, boolean cancel, long delayNanos) {
        public static TimerAction set(TimerType type, long delayNanos) {
            return new TimerAction(type, false, delayNanos);
        }

        public static TimerAction cancel(TimerType type) {
            return new TimerAction(type, true, 0L);
        }
    }

    public final List<OutboundRpc> sends = new ArrayList<>();
    public final List<TimerAction> timers = new ArrayList<>();

    /**
     * 需要向其发送InstallSnapshot的peer——其 {@code nextIndex} 已落在被压缩掉（truncatePrefix）的log之前，
     * 无法用AppendEntries复制。core只决定“谁需要快照”；{@code RaftNode} 负责实际的分块发送（读snapshot字节、
     * 跟踪per-peer offset、按响应的 {@code bytes_stored} 断点续传）——快照字节是effects/IO，不进core。
     */
    public final List<NodeId> installTargets = new ArrayList<>();

    /**
     * leadership transfer：core决定向该目标发送TimeoutNow（让它立即发起选举），由 {@link RaftNode}
     * 经 {@code transport.sendTimeoutNow} 执行。null表示本次转换无transfer动作。
     */
    public NodeId timeoutNowTarget;

    /**
     * 本次转换中该节点失去了leadership（leader → follower退位）。{@code RaftNode} 收到后应让该leader
     * 尚未提交的pending propose future以 {@code NotLeaderException} 失败（redirect-not-proxy），避免
     * 客户端的future永久挂起。follower截断路径也会复用这一信号。
     */
    public boolean leadershipLost;

    /**
     * 成员变更：本次转换中leader追加了一条 {@code CONFIG} entry，其log index记于此（0 = 无）。
     * {@code RaftNode} 据此把对应的成员变更future绑定到该index，待其提交后完成。{@link #appendedConfigServer}
     * 非null时表示这是learner<b>追平后自动提升</b>（addServer的第二步，异步触发）所追加的CONFIG——
     * {@code RaftNode} 需把按“新服务器id”暂存的add future迁移到该index 下；removeServer的同步路径则由
     * 调用方直接用返回的index绑定，不设置 {@code appendedConfigServer}。
     */
    public long appendedConfigIndex;

    /** 见 {@link #appendedConfigIndex}：learner自动提升所添加的服务器id；非提升路径为null。 */
    public NodeId appendedConfigServer;

    /**
     * joint consensus：本次转换中由 {@code maybeFinishJoint} 追加了<b>最终Cnew简单配置</b>（联合配置提交后的第二步）。
     * {@code RaftNode} 据此把按目标暂存的changeMembership future迁到 {@link #appendedConfigIndex}（Cnew的index）下，
     * 待其提交时完成（即整个原子多服务器变更完成）。
     */
    public boolean appendedFinalConfigForJoint;

    /**
     * 运行时成员变更的传输层接线：本次转换中生效配置发生变化或学到了新的peer endpoint，{@code RaftNode}
     * 应据此把core的endpoint目录（{@link RaftCore#knownEndpoints()}）推给传输层
     * （{@code RaftTransport.updatePeers}），使leader能路由到运行时新增的节点、新节点也能在学到committed配置后
     * 路由回其它peer。sim传输忽略该信号（进程内无需连接）。
     */
    public boolean refreshTransportPeers;
}
