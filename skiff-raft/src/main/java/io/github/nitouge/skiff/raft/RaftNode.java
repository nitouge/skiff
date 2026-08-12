package io.github.nitouge.skiff.raft;

import com.google.protobuf.ByteString;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.metrics.Metrics;
import io.github.nitouge.skiff.common.metrics.NoOpMetrics;
import io.github.nitouge.skiff.common.time.Clock;
import io.github.nitouge.skiff.common.time.RaftScheduler;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.core.Configuration;
import io.github.nitouge.skiff.raft.core.RaftCore;
import io.github.nitouge.skiff.raft.core.RaftState;
import io.github.nitouge.skiff.raft.core.StepResult;
import io.github.nitouge.skiff.raft.memory.ApplyContextImpl;
import io.github.nitouge.skiff.raft.memory.InMemoryApplyBatchSink;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;
import io.github.nitouge.skiff.raft.memory.NoOpRaftTransport;
import io.github.nitouge.skiff.raft.snapshot.ByteArraySnapshotReader;
import io.github.nitouge.skiff.raft.snapshot.ByteArraySnapshotWriter;

import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.raft.ApplyContext;
import io.github.nitouge.skiff.storage.raft.RaftLogStorage;
import io.github.nitouge.skiff.storage.raft.RaftMetaStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * 单线程Raft节点：拥有一条MPSC邮箱（mailbox，由注入的 {@link RaftScheduler} 实现），把外部输入
 * （propose/入站RPC/计时器/传输回调）串行喂给纯逻辑核心 {@link RaftCore}，再执行核心返回的
 * {@link StepResult} 效果（设置计时器、发送RPC），并运行apply循环把已提交entry应用到
 * {@link StateMachine}、完成propose的future。
 *
 * <p>所有consensus状态变更都发生在调度线程上；sim模式下该线程即test driver线程（确定性）。读取
 * 状态的访问器仅在调度线程静默后才保证一致（sim中由 {@code SimCluster} 保证）。
 *
 * <p>完整Raft：选举（Pre-Vote/lease/transfer）、RequestVote、AppendEntries、InstallSnapshot、commit/apply、
 * 成员变更（单服务器 + joint consensus）均已实现；effect由 {@link #applyEffects} 执行。
 */
public final class RaftNode implements RaftRpcService {

    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(1);
    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);

    /** 可观测性：指标门面（默认NoOp，可经 {@link #setMetrics} 注入Micrometer适配器）+ 上次观测到的角色（检测转换）。 */
    private Metrics metrics = NoOpMetrics.INSTANCE;
    private Role lastObservedRole = Role.FOLLOWER;

    /**
     * 存储引擎（可选）。注入后，每个调度线程tick（即 {@link #applyCommitted} 末尾）会调一次
     * {@link StorageEngine#onTick()}，给引擎一个机会按其FlushPolicy触发flush。
     * 不注入则 no-op，与 RocksDB 等自带调度的引擎兼容。
     */
    private StorageEngine storageEngine;

    /** 本节点身份（集群内唯一）；用于日志/MDC、投票、成员判定。 */
    private final NodeId id;

    /** Bootstrap集群配置（初始成员 + endpoint目录种子）；运行时生效配置由log重算，见 {@link RaftCore}。 */
    private final ClusterConfig cluster;

    /** Raft日志持久化（append/truncate/读取entry）；由存储引擎适配，崩溃后据此恢复。 */
    private final RaftLogStorage logStorage;

    /** Raft元数据持久化（currentTerm/votedFor）；投票前必须fsync，保证选举安全。 */
    private final RaftMetaStorage meta;

    /** 上层状态机：apply已提交entry、生成/恢复快照（KV场景即 {@code KvStateMachine}）。 */
    private final StateMachine stateMachine;

    /** 节点间RPC传输：发送投票/AppendEntries/InstallSnapshot并回调响应。 */
    private final RaftTransport transport;

    /** 单线程调度器（MPSC邮箱）：把所有输入串行喂给调度线程，consensus状态变更皆在此线程发生。 */
    private final RaftScheduler scheduler;

    /** 时钟抽象：生产为 {@link SystemClock}，sim为可控假时钟（确定性测试）。 */
    private final Clock clock;

    /** Raft计时参数：心跳间隔、选举超时区间（heartbeat/election min-max）。 */
    private final RaftTiming timing;

    /** 纯逻辑决策核心：在 {@link #state} 上做状态转换，以 {@link StepResult} 返回副作用交本类执行。 */
    private final RaftCore core;

    /** apply批次落盘出口：把状态机apply产生的写批次（data+lastApplied+session）原子提交（内存/engine-backed）。 */
    private final ApplyBatchSink batchSink;

    /** 单线程独占的Raft运行时状态（term/log视图/角色/commit等），由 {@link #core} 原地变更。 */
    private final RaftState state = new RaftState();

    /**
     * {@link #stop()} 后置位：使本实例彻底inert。生产环境每个节点独占一个 {@code SingleThreadRaftScheduler}，
     * close()即shutdownNow 丢弃所有残留任务/回调；本flag让<b>迟到的异步RPC响应回调</b>同样被丢弃，避免一个
     * 已stop的节点仍处理回调、re-arm计时器、发送RPC（在sim折磨测试里尤为关键：调度器是<b>共享</b>的、不会
     * 关闭，否则一个已crash的旧实例可能被迟到响应“复活”而与重启后的新实例同id并行、争用同一持久化存储）。
     */
    private volatile boolean stopped;

    /**
     * 一条等待commit+apply的propose；记录entry的term以识别该log槽位是否被其它term的entry取代，
     * 以及一个截止时刻 {@code deadlineNanos}：超过则由 {@link #failExpiredClientRequests} 以TimeoutException失败，
     * 避免在“少数派分区里仍自认leader、永不提交也永不退位”的节点上无限堆积（见README/审计#6）。
     */
    private record Pending(long term, long deadlineNanos, CompletableFuture<ProposeResult> future) {
    }

    /** propose的结果：已提交entry的 {@code index} + 状态机 {@code apply} 的返回值（KV写为结果字节，如OK/1/0/自增后值）。 */
    public record ProposeResult(long index, Object value) {
    }

    private final Map<Long, Pending> pendingByIndex = new HashMap<>();

    private final EnumMap<StepResult.TimerType, RaftScheduler.ScheduledHandle> timers =
            new EnumMap<>(StepResult.TimerType.class);

    // ---- 成员变更future ------------------------------------------------
    /** addServer：尚未追加CONFIG（learner追赶中）的add future，按“新服务器id”暂存；提升时迁入 {@link #pendingConfig}。 */
    private final Map<NodeId, CompletableFuture<Void>> pendingAdd = new HashMap<>();

    /** 已追加但尚未提交的成员变更future，按CONFIG entry的index暂存；该index提交后完成。 */
    private final Map<Long, CompletableFuture<Void>> pendingConfig = new HashMap<>();

    /**
     * changeMembership：联合配置阶段暂存的future；最终Cnew被追加时迁入 {@link #pendingConfig}，
     * 待Cnew提交完成。一次至多一个（前置条件保证）。
     */
    private CompletableFuture<Void> pendingChangeMembership;

    // ---- snapshot/install ---------------------------------------------

    private static final int DEFAULT_SNAPSHOT_THRESHOLD = 10_000; // 自firstLogIndex起累积这么多entry后压缩

    private static final int INSTALL_CHUNK_BYTES = 1024 * 1024; // 每块1MiB

    private int snapshotThreshold = DEFAULT_SNAPSHOT_THRESHOLD;

    /** 当前本地snapshot字节（用于向lagging follower发送）；null = 尚未生成（重启后惰性重建）。 */
    private byte[] snapshotBytes;
    private SnapshotMeta localSnapshotMeta = SnapshotMeta.getDefaultInstance();

    /** leader侧：每个peer正在进行的install发送进度。 */
    private static final class InstallSend {
        final byte[] bytes;
        final SnapshotMeta meta;
        long offset;
        boolean inFlight;

        InstallSend(byte[] bytes, SnapshotMeta meta) {
            this.bytes = bytes;
            this.meta = meta;
        }
    }

    private final Map<NodeId, InstallSend> installs = new HashMap<>();

    /** follower侧：正在接收的install缓冲（按offset顺序累积）。 */
    private ByteArrayOutputStream installRecvBuf;

    // ---- ReadIndex（线性一致读）/leader租约 ------------------------

    /**
     * 一个待提供的ReadIndex读：leadership确认 + 状态追平后由 {@link #serveReadyReads} 提供，退位时失败。
     * {@code broadcastNanos} 为慢路径下发起心跳轮的时刻（用于被确认后续约leader租约）。
     */
    private record PendingRead(
            RaftCore.ReadTicket ticket,
            long broadcastNanos,
            long deadlineNanos,
            CompletableFuture<?> future,
            Runnable serve) {
    }

    private final List<PendingRead> pendingReads = new ArrayList<>();

    /** follower：最近一次有效leader接触（AppendEntries/InstallSnapshot）的时刻——用于leader-stickiness。 */
    private long lastLeaderContactNanos;

    /** leader租约（opt-in）：在租约内可跳过心跳轮直接本地读。租约由“被quorum确认的心跳广播时刻”续期。 */
    private boolean leaseReadsEnabled;
    private long leaseExpiryNanos;

    /**
     * 客户端请求（propose/线性一致读）截止时长。超时未完成即以 {@link TimeoutException} 失败并移出pending——
     * 否则一个停留在少数派分区、仍自认leader（本设计不做CheckQuorum，见ReadIndex测试）的节点会让在途请求永久
     * 挂起、pending映射无限膨胀。默认30s：远大于选举超时，正常路径绝不触发，仅兜底真正卡死的请求（审计#6）。
     */
    private long requestTimeoutNanos = Duration.ofSeconds(30).toNanos();

    /** 构造（内存apply batch sink；sim用）。 */
    public RaftNode(
            NodeId id,
            ClusterConfig cluster,
            RaftLogStorage logStorage,
            RaftMetaStorage meta,
            StateMachine stateMachine,
            RaftTransport transport,
            RaftScheduler scheduler,
            Clock clock,
            RaftTiming timing,
            long randomSeed) {

        this(id, cluster, logStorage, meta, stateMachine, transport, scheduler, clock, timing, randomSeed, new InMemoryApplyBatchSink());
    }

    /** 主构造（含apply batch sink）：注入engine-backed sink，使apply（data+lastApplied+session）持久化。 */
    public RaftNode(
            NodeId id,
            ClusterConfig cluster,
            RaftLogStorage logStorage,
            RaftMetaStorage meta,
            StateMachine stateMachine,
            RaftTransport transport,
            RaftScheduler scheduler,
            Clock clock,
            RaftTiming timing,
            long randomSeed,
            ApplyBatchSink batchSink) {

        this(id, cluster, logStorage, meta, stateMachine, transport, scheduler, clock, timing, randomSeed, batchSink, false);
    }

    /**
     * {@code joining=true} 时以<b>空</b> bootstrap配置启动——运行时加入集群的新节点不是任何人的voter、绝不
     * 发起选举，待经AppendEntries/InstallSnapshot收到一条把它纳入的committed {@code CONFIG} 后才成为voter（并从
     * 该配置学到全体peer的endpoint）。{@code cluster} 仅需含自身（用于自身endpoint）。
     */
    public RaftNode(
            NodeId id,
            ClusterConfig cluster,
            RaftLogStorage logStorage,
            RaftMetaStorage meta,
            StateMachine stateMachine,
            RaftTransport transport,
            RaftScheduler scheduler,
            Clock clock,
            RaftTiming timing,
            long randomSeed,
            ApplyBatchSink batchSink,
            boolean joining) {
        this.id = id;
        this.cluster = cluster;
        this.logStorage = logStorage;
        this.meta = meta;
        this.stateMachine = stateMachine;
        this.transport = transport;
        this.scheduler = scheduler;
        this.clock = clock;
        this.timing = timing;
        this.batchSink = batchSink;
        this.core = joining ? new RaftCore(id, Configuration.EMPTY, cluster.peers(), logStorage, meta, timing, new Random(randomSeed))
                : new RaftCore(id, cluster, logStorage, meta, timing, new Random(randomSeed));
    }

    /**
     * 便捷构造（引导占位/单节点）：内存log/meta + 内存KV状态机 + 单线程生产调度器（在 {@link #start()}之前不创建线程）+ 无传输。
     */
    public RaftNode(NodeId id, ClusterConfig cluster) {
        this(id, cluster, new InMemoryRaftMeta());
    }

    /** 中间构造：先有meta，才能把它注入 {@link InMemoryRaftLog}（termAt需经meta取压缩边界term）。 */
    private RaftNode(NodeId id, ClusterConfig cluster, InMemoryRaftMeta meta) {
        this(
                id,
                cluster,
                new InMemoryRaftLog(meta),
                meta,
                new InMemoryKvStateMachine(),
                new NoOpRaftTransport(),
                new SingleThreadRaftScheduler(id.value()),
                SystemClock.INSTANCE,
                RaftTiming.defaults(),
                0L);
    }

    public NodeId id() {
        return id;
    }

    public ClusterConfig cluster() {
        return cluster;
    }

    public StateMachine stateMachine() {
        return stateMachine;
    }

    // ---- 可观测性 ------------------------------------------------------

    /** 注入指标实现。在 {@link #start()} 前调用；默认 {@link NoOpMetrics}。 */
    public void setMetrics(Metrics metrics) {
        this.metrics = metrics == null ? NoOpMetrics.INSTANCE : metrics;
    }

    /**
     * 注入存储引擎（可选），使apply循环末尾驱动其 {@link StorageEngine#onTick()}——让引擎按其FlushPolicy
     * 自行决定是否flush。在 {@link #start()} 前调用；不注入则存储维护不由本节点驱动（适用于自带后台调度的引擎）。
     */
    public void setStorageEngine(StorageEngine storageEngine) {
        this.storageEngine = storageEngine;
    }

    /** 注册可观测性gauge。供应器在采集时读取consensus状态——metrics容忍近似/略陈旧读取（非正确性路径），故不强制在调度线程读。 */
    private void registerGauges() {
        metrics.registerGauge("raft.term", meta::currentTerm);
        metrics.registerGauge("raft.commit.index", () -> state.commitIndex);
        metrics.registerGauge("raft.last.applied", () -> state.lastApplied);
        metrics.registerGauge("raft.log.last.index", logStorage::lastLogIndex);
        metrics.registerGauge("raft.role", () -> state.role.ordinal());
        metrics.registerGauge("raft.is.leader", () -> state.role == Role.LEADER ? 1 : 0);
        metrics.registerGauge(
                "raft.replication.maxlag",
                () -> state.role == Role.LEADER ? state.maxReplicationLag(logStorage.lastLogIndex()) : 0);
    }

    /** 角色转换观测（在每步 {@link #applyEffects} 末调用）：计数 + INFO日志（带MDC：nodeId|term|role|leaderId|commit）。 */
    private void observeTransitions() {
        Role now = state.role;
        if (now == lastObservedRole) {
            return;
        }
        switch (now) {
            case LEADER -> {
                metrics.counter("raft.leader.elected");
                logTransition("became LEADER");
            }
            case CANDIDATE -> {
                metrics.counter("raft.election.started");
                logTransition("became CANDIDATE");
            }
            case FOLLOWER -> {
                if (lastObservedRole == Role.LEADER) {
                    metrics.counter("raft.leader.stepdown");
                }
                logTransition("became FOLLOWER");
            }
            default -> {
                // 不会发生
            }
        }
        lastObservedRole = now;
    }

    private void logTransition(String what) {
        if (!log.isInfoEnabled()) {
            return;
        }
        MDC.put("nodeId", id.value());
        MDC.put("term", Long.toString(meta.currentTerm()));
        MDC.put("role", state.role.name());
        MDC.put("leaderId", String.valueOf(state.leaderId));
        MDC.put("commitIndex", Long.toString(state.commitIndex));
        try {
            log.info("{} term={} leader={} commit={} applied={}", what, meta.currentTerm(), state.leaderId, state.commitIndex, state.lastApplied);
        } finally {
            MDC.clear();
        }
    }

    /**
     * 生产态状态转储（RaftStateDumper）：单行可读的节点观测态——把一次失败/异常归约为可复现快照。线程注意：在
     * 调度线程静默后读取才一致（sim由SimCluster保证；生产用于人工诊断，近似读可接受）。
     */
    public String stateReport() {
        return "node=" + id.value()
                + " role=" + state.role
                + " term=" + meta.currentTerm()
                + " leader=" + state.leaderId
                + " commit=" + state.commitIndex
                + " applied=" + state.lastApplied
                + " log=[" + logStorage.firstLogIndex() + ".." + logStorage.lastLogIndex() + "]"
                + " maxLag=" + (state.role == Role.LEADER ? state.maxReplicationLag(logStorage.lastLogIndex()) : 0);
    }

    // ---- 生命周期 ------------------------------------------------------------

    public void start() {
        registerGauges();
        scheduler.start();
        scheduler.execute(
                () -> {
                    // 恢复：从“持久化状态机已应用到的index”续接（已提交 ≥ 已应用）。但必须不低于snapshot边界——
                    // snapshot是“≤ lastIncludedIndex的entry全部已应用并落盘”的持久保证，而持久化KvStateMachine的
                    // lastAppliedIndex仅在DATA entry落盘时推进（NOOP/CONFIG 不写状态机、不更新它）。当snapshot边界
                    // 恰落在NOOP/CONFIG上（如选举后无新写、或成员变更后），它会滞后于边界；若不取较大者，恢复后
                    // lastApplied会低于firstLogIndex-1，之后commitIndex推进时applyCommitted会去读已被前缀压缩掉的
                    // entry → IndexOutOfBounds（节点崩溃/卡死）。取max修复，且对“边界处NOOP/CONFIG不改数据”而言安全。
                    long snapshotIndex = meta.snapshotMeta().getLastIncludedIndex();
                    state.lastApplied = Math.max(stateMachine.lastAppliedIndex(), snapshotIndex);
                    state.commitIndex = Math.max(state.commitIndex, state.lastApplied);
                    StepResult out = new StepResult();
                    core.start(state, out);
                    applyEffects(out);
                    applyCommitted();
                });
    }

    public void stop() {
        stopped = true; // 先置位：此后迟到的异步回调一律no-op（见submitIfRunning/timerTask）
        // 先关调度器：close() = shutdownNow + awaitTermination，会join调度线程。此后再没有别的线程在applyEffects
        // 里结构性改timers EnumMap（修复stop与调度线程并发改非线程安全EnumMap的数据竞争），pending*映射也不再
        // 被任何任务触碰，故下面的清理是单线程安全的（awaitTermination返回建立happens-before）。
        scheduler.close();
        for (RaftScheduler.ScheduledHandle h : timers.values()) { // shutdownNow已取消队列任务，此处取消句柄为双保险
            if (h != null) {
                h.cancel();
            }
        }
        timers.clear();
        // 失败所有在途客户端future（propose/线性一致读/成员变更）：否则其调用方将永久挂起——stop()之前
        // 这些future既不会被commit/serve完成、也不会被failPending完成（failPending 只在退位时触发）。
        drainPendingOnStop();
    }

    /**
     * {@link #stop()} 时无条件失败所有在途future，避免调用方永久挂起。仅在调度器已关闭（调度线程已终止）后调用，
     * 故对pending*映射的访问是单线程安全的。
     */
    private void drainPendingOnStop() {
        IllegalStateException ex = new IllegalStateException("raft node stopped");
        for (Pending p : pendingByIndex.values()) {
            p.future().completeExceptionally(ex);
        }
        pendingByIndex.clear();
        for (PendingRead pr : pendingReads) {
            pr.future().completeExceptionally(ex);
        }
        pendingReads.clear();
        for (CompletableFuture<Void> f : pendingAdd.values()) {
            f.completeExceptionally(ex);
        }
        pendingAdd.clear();
        for (CompletableFuture<Void> f : pendingConfig.values()) {
            f.completeExceptionally(ex);
        }
        pendingConfig.clear();
        if (pendingChangeMembership != null) {
            pendingChangeMembership.completeExceptionally(ex);
            pendingChangeMembership = null;
        }
    }

    /**
     * 把一段“处理异步RPC响应”的工作提交到调度线程，但若本实例已 {@link #stop()} 则丢弃——使已stop的节点
     * 不再被迟到的响应回调驱动（不re-arm计时器、不发RPC、不动状态）。提交时与运行时各检一次，覆盖共享调度器。
     */
    private void submitIfRunning(Runnable r) {
        if (stopped) {
            return;
        }
        scheduler.execute(
                () -> {
                    if (!stopped) {
                        r.run();
                    }
                });
    }

    // ---- 客户端/RPC入口（全部投递到调度线程）-------------------------------

    /** 提交一条命令以复制；future在该entry被commit并apply后以其index完成。 */
    public CompletableFuture<Long> propose(byte[] command) {
        return proposeForResult(command).thenApply(ProposeResult::index);
    }

    /**
     * 与 {@link #propose} 相同，但future额外携带状态机 {@code apply} 的返回值（如RESP写需要的OK/1/0/
     * 自增后值）；非leader仍以 {@code NotLeaderException} 失败（redirect-not-proxy）。
     */
    public CompletableFuture<ProposeResult> proposeForResult(byte[] command) {
        CompletableFuture<ProposeResult> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        StepResult out = new StepResult();
                        try {
                            long index = core.propose(state, command, out);
                            metrics.counter("raft.propose.total");
                            pendingByIndex.put(index, new Pending(meta.currentTerm(), clock.nowNanos() + requestTimeoutNanos, future));
                            applyEffects(out);
                            applyCommitted();
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            // 调度器已关闭/拒绝（stop后）：返回失败future，而非同步抛出——与handle*对齐，调用方总能拿到完成的future。
            future.completeExceptionally(e);
        }
        return future;
    }

    @Override
    public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest request) {
        CompletableFuture<RequestVoteResponse> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        log.debug("{} recv vote req from {} term={} preVote={} lastIdx={} lastTerm={}",
                                id.value(), request.getCandidateId(), request.getTerm(),
                                request.getPreVote(), request.getLastLogIndex(), request.getLastLogTerm());
                        StepResult out = new StepResult();
                        // leader-stickiness：我是leader，或最近electionMin内听到过leader → 认为leader仍在。
                        boolean leaderIsLive =
                                state.role == Role.LEADER
                                        || (state.leaderId != null
                                        && clock.nowNanos() - lastLeaderContactNanos < timing.electionMinNanos());
                        RequestVoteResponse resp = core.onRequestVote(state, request, leaderIsLive, out);
                        applyEffects(out);
                        future.complete(resp);
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e); // 如调度器尚未启动：以异常完成（让发起方超时），不向传输层同步抛出
        }
        return future;
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> handleAppendEntries(AppendEntriesRequest request) {
        CompletableFuture<AppendEntriesResponse> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        if (request.getTerm() >= meta.currentTerm()) {
                            lastLeaderContactNanos = clock.nowNanos(); // 有效leader接触（即便log冲突被拒也算）
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("{} recv appendEntries from {} term={} prevIdx={} entries={} leaderCommit={}",
                                    id.value(), request.getLeaderId(), request.getTerm(),
                                    request.getPrevLogIndex(), request.getEntriesCount(), request.getLeaderCommit());
                        }
                        StepResult out = new StepResult();
                        AppendEntriesResponse resp = core.onAppendEntries(state, request, out);
                        applyEffects(out);
                        applyCommitted(); // follower侧commit推进后apply（多副本状态机收敛）
                        future.complete(resp);
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(InstallSnapshotRequest request) {
        CompletableFuture<InstallSnapshotResponse> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        try {
                            if (request.getTerm() >= meta.currentTerm()) {
                                lastLeaderContactNanos = clock.nowNanos(); // 有效leader接触（stickiness）
                            }
                            StepResult out = new StepResult();
                            RaftCore.InstallAction action = core.onInstallSnapshot(state, request, out);
                            long bytesStored;
                            if (!action.accept()) {
                                bytesStored = 0; // 陈旧term：拒绝
                            } else if (action.install()) {
                                bytesStored = receiveInstallChunk(request);
                                if (request.getDone() && request.getOffset() == bytesStored - request.getData().size()) {
                                    // 完整收齐（最后一块按序到达）：原子地（按可恢复顺序）安装。
                                    installReceived(request.getMeta());
                                    core.completeInstall(state, request.getMeta());
                                }
                            } else {
                                // skip-install：已应用到该点，接受协议但不安装（安装会让lastApplied回退）。
                                bytesStored = request.getOffset() + request.getData().size();
                            }
                            applyEffects(out);
                            applyCommitted();
                            future.complete(InstallSnapshotResponse.newBuilder()
                                    .setTerm(meta.currentTerm())
                                    .setBytesStored(bytesStored)
                                    .build());
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /** 测试可在 {@link #start()} 前调低快照阈值以触发压缩。 */
    public void setSnapshotThreshold(int entries) {
        this.snapshotThreshold = entries;
    }

    @Override
    public void handleTimeoutNow(TimeoutNowRequest request) {
        try {
            scheduler.execute(
                    () -> {
                        StepResult out = new StepResult();
                        core.onTimeoutNow(state, request, out);
                        applyEffects(out);
                        applyCommitted();
                    });
        } catch (RuntimeException e) {
            // 调度器已关闭：忽略（fire-and-forget，发起方不等待响应）。
        }
    }

    /**
     * 优雅leadership transfer（仅leader）：让 {@code target} 追平后向其发TimeoutNow，使其立即发起选举接任。
     * 返回的future在<b>发起</b>（已发TimeoutNow或已开始追平目标）后完成；真正的领导权切换由后续心跳体现。
     */
    public CompletableFuture<Void> transferLeadership(NodeId target) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        try {
                            StepResult out = new StepResult();
                            core.transferLeadership(state, target, out);
                            applyEffects(out);
                            applyCommitted();
                            future.complete(null);
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /** 开/关leader租约快速路径读（opt-in）。在 {@link #start()} 前设置。 */
    public void setLeaseReads(boolean enabled) {
        this.leaseReadsEnabled = enabled;
    }

    /** 设置客户端请求（propose/read）截止时长。在 {@link #start()} 前设置；默认30s。见 {@link #requestTimeoutNanos}。 */
    public void setRequestTimeout(Duration timeout) {
        this.requestTimeoutNanos = timeout.toNanos();
    }

    // ---- 成员变更（single-server）----------------------------------------

    /**
     * 添加一个服务器（仅leader）。新服务器先以非投票learner身份加入并追赶，追平后由core自动追加CONFIG提升为
     * 投票者。返回的future在“把它纳入投票者的CONFIG entry提交”后完成；前置条件不满足/退位则以异常失败。调用前
     * 须保证传输层能路由到 {@code newServer}（sim中先 {@code register}；Netty中先知其endpoint）。
     */
    public CompletableFuture<Void> addServer(NodeId newServer) {
        return addServer(newServer, null);
    }

    /**
     * 带 {@code endpoint} 的 {@link #addServer}——运行时新增节点提供其 {@code host:port}，使leader能立即路由到它
     * 开始追赶，并把endpoint写进复制出去的 {@code CONFIG}（任一新leader也能路由）。Netty部署用此重载；sim用无参版。
     */
    public CompletableFuture<Void> addServer(NodeId newServer, Endpoint endpoint) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        try {
                            CompletableFuture<Void> prev = pendingAdd.putIfAbsent(newServer, future);
                            if (prev != null) {
                                future.completeExceptionally(new IllegalStateException("add already in progress for " + newServer));
                                return;
                            }
                            StepResult out = new StepResult();
                            try {
                                core.addServer(state, newServer, endpoint, out);
                            } catch (RuntimeException e) {
                                pendingAdd.remove(newServer, future);
                                throw e;
                            }
                            applyEffects(out);
                            applyCommitted();
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /**
     * 移除一个服务器（仅leader）。追加一条把该投票者移出的CONFIG entry（一经append即生效）。返回的future在该
     * CONFIG entry提交后完成；移除leader自身时，leader在该entry提交后退位、随后future完成。
     */
    public CompletableFuture<Void> removeServer(NodeId server) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        try {
                            StepResult out = new StepResult();
                            long index = core.removeServer(state, server, out);
                            pendingConfig.put(index, future); // 该index提交后由applyCommitted完成
                            applyEffects(out);
                            applyCommitted();
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /**
     * <b>原子多服务器成员变更（joint consensus）</b>：把投票者集合一步换成 {@code newVoters}（可同时增删多个）。
     * 仅leader。经联合配置C_{old,new} 过渡（quorum须同时是Cold与Cnew多数派），联合配置提交后自动追加并提交最终
     * Cnew。返回的future在<b>整个变更完成（Cnew提交）</b>后完成；移除leader自身时leader在Cnew提交后退位、future完成。
     * 新加入的服务器须能被传输层路由到（sim中先 {@code register}）。
     */
    public CompletableFuture<Void> changeMembership(Collection<NodeId> newVoters) {
        return changeMembership(newVoters, java.util.Map.of());
    }

    /**
     * 带endpoint的 {@link #changeMembership}——{@code newVoters} 中的新节点经 {@code endpoints} 提供 {@code host:port}，
     * 使joint期间leader能路由到它们、它们也能在Cold/Cnew两侧多数派中ack。Netty部署用此重载；sim用无参版。
     */
    public CompletableFuture<Void> changeMembership(Collection<NodeId> newVoters, Map<NodeId, Endpoint> endpoints) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        try {
                            if (pendingChangeMembership != null) {
                                future.completeExceptionally(new IllegalStateException("a membership change is already in progress"));
                                return;
                            }
                            StepResult out = new StepResult();
                            core.changeMembership(state, newVoters, endpoints, out); // 追加联合配置
                            pendingChangeMembership = future; // 待最终Cnew提交时完成（见applyEffects迁移 + applyCommitted）
                            applyEffects(out);
                            applyCommitted();
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /**
     * 当前生效配置的<b>全体投票者</b>（仅在调度线程静默后读取才一致）：简单配置即其集合；joint过渡期为
     * Cold∪Cnew——这正是复制/计票实际使用的集合，故过渡期不会漏报仍在参与的节点（修复MEMBERS漏报）。
     * 变更完成后回到简单配置，此时与目标Cnew 一致，供测试断言成员变更结果。
     */
    public java.util.List<NodeId> currentVoters() {
        return state.config.allVoters();
    }

    /** leader租约时长：electionMin减去时钟漂移界限（默认1/5），保证短于任一follower的最短选举超时。 */
    private long leaseSpanNanos() {
        return timing.electionMinNanos() - timing.electionMinNanos() / 5;
    }

    /**
     * 线性一致读（ReadIndex）：在调度线程上发起——非leader以 {@link NotLeaderException} 失败（由上层redirect）。
     * 读在“当前term NO-OP已提交（lastApplied追平readIndex）”且“一轮心跳被quorum ack（确认仍是leader）”后，
     * 在调度线程上运行 {@code readFn} 并以其结果完成；退位则以 {@code NotLeaderException} 失败。
     * 返回值线性一致：不早于任何在本调用前已被ack的写。
     */
    public <T> CompletableFuture<T> read(Supplier<T> readFn) {
        CompletableFuture<T> future = new CompletableFuture<>();
        try {
            scheduler.execute(
                    () -> {
                        try {
                            long now = clock.nowNanos();
                            // 租约快速路径（opt-in）：租约内可跳过心跳轮（startRead不广播、confirmContext=0）。
                            boolean leaseValid = leaseReadsEnabled && state.role == Role.LEADER && now < leaseExpiryNanos;
                            StepResult out = new StepResult();
                            RaftCore.ReadTicket ticket = core.startRead(state, leaseValid, out);
                            long broadcastNanos = leaseValid ? 0L : now; // 慢路径：记录广播时刻用于续约
                            pendingReads.add(
                                    new PendingRead(
                                            ticket,
                                            broadcastNanos,
                                            now + requestTimeoutNanos,
                                            future,
                                            () -> {
                                                try {
                                                    future.complete(readFn.get());
                                                } catch (RuntimeException e) {
                                                    future.completeExceptionally(e);
                                                }
                                            }));
                            applyEffects(out);
                            applyCommitted(); // 触发serveReadyReads（单节点/已确认可立即提供）
                        } catch (RuntimeException e) {
                            future.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    /**
     * 在调度线程上运行一个只读快照并经future返回结果。<b>非线性一致</b>：不做ReadIndex的leadership确认，
     * 旧leader可能返回陈旧值——仅作follower本地stale读（opt-in）或内部一致快照（如INFO）之用；线性一致读用 {@link #read}。
     */
    public <T> CompletableFuture<T> onLoop(java.util.function.Supplier<T> read) {
        CompletableFuture<T> future = new CompletableFuture<>();
        scheduler.execute(
                () -> {
                    try {
                        future.complete(read.get());
                    } catch (RuntimeException e) {
                        future.completeExceptionally(e);
                    }
                });
        return future;
    }

    // ---- 访问器（仅在调度线程静默后读取才一致）--------------------------------

    public Role role() {
        return state.role;
    }

    public long currentTerm() {
        return meta.currentTerm();
    }

    public long commitIndex() {
        return state.commitIndex;
    }

    public long lastApplied() {
        return state.lastApplied;
    }

    public NodeId leaderId() {
        return state.leaderId;
    }

    public long lastLogIndex() {
        return logStorage.lastLogIndex();
    }

    public long firstLogIndex() {
        return logStorage.firstLogIndex();
    }

    /** 某index处entry的term（用于跨节点的Log Matching不变量校验）。 */
    public long logTermAt(long index) {
        return logStorage.termAt(index);
    }

    /** 仅log entry的确定性摘要（用于跨节点的“日志收敛”断言）。 */
    public String logDigest() {
        StringBuilder sb = new StringBuilder("[");
        for (long i = logStorage.firstLogIndex(); i <= logStorage.lastLogIndex(); i++) {
            LogEntry e = logStorage.getEntry(i);
            sb.append(e.getIndex()).append(':').append(e.getTerm()).append(':').append(e.getType());
            if (i < logStorage.lastLogIndex()) {
                sb.append(',');
            }
        }
        return sb.append(']').toString();
    }

    /**
     * 该节点可观测状态的确定性摘要（role/term/commit/applied/全部log entry的term+type）。
     * 用于“相同seed复现逐字节一致history”断言。
     */
    public String stateDigest() {
        StringBuilder sb = new StringBuilder();
        sb.append("role=").append(state.role)
                .append(" term=").append(meta.currentTerm())
                .append(" commit=").append(state.commitIndex)
                .append(" applied=").append(state.lastApplied)
                .append(" log=[");
        for (long i = logStorage.firstLogIndex(); i <= logStorage.lastLogIndex(); i++) {
            LogEntry e = logStorage.getEntry(i);
            sb.append(e.getIndex()).append(':').append(e.getTerm()).append(':').append(e.getType());
            if (i < logStorage.lastLogIndex()) {
                sb.append(',');
            }
        }
        sb.append(']');
        return sb.toString();
    }

    // ---- 效果执行 ------------------------------------------------------------

    /**
     * 执行 {@link RaftCore} 返回的一批副作用（{@link StepResult}）：刷新传输层peer表、增删计时器、发送RPC、
     * 触发InstallSnapshot、迁移成员变更future、退位时失败pending、观测角色转换。仅在调度线程上调用，故无锁。
     */
    private void applyEffects(StepResult out) {
        if (out.refreshTransportPeers) {
            // 生效配置变化/学到新endpoint → 先把peer表推给传输层，确保随后的发送能路由到运行时新增的节点。
            transport.updatePeers(core.knownEndpoints());
        }
        for (StepResult.TimerAction ta : out.timers) {
            RaftScheduler.ScheduledHandle old = timers.remove(ta.type());
            if (old != null) {
                old.cancel();
            }
            if (!ta.cancel()) {
                RaftScheduler.ScheduledHandle h = scheduler.schedule(timerTask(ta.type()), ta.delayNanos());
                timers.put(ta.type(), h);
            }
        }
        for (StepResult.OutboundRpc rpc : out.sends) {
            send(rpc);
        }
        for (NodeId peer : out.installTargets) {
            startInstall(peer); // peer需要的entry已被压缩 → 改发InstallSnapshot（分块）
        }
        if (out.timeoutNowTarget != null) {
            transport.sendTimeoutNow(
                    out.timeoutNowTarget,
                    TimeoutNowRequest.newBuilder().setTerm(meta.currentTerm()).setLeaderId(id.value()).build());
        }
        if (out.appendedConfigServer != null && out.appendedConfigIndex > 0) {
            // learner追平后被自动提升为voter（addServer第二步）：把按id暂存的add future迁到该CONFIG index下，
            // 待其提交时由applyCommitted完成（removeServer的同步路径不设置appendedConfigServer，其future已按index暂存）。
            CompletableFuture<Void> f = pendingAdd.remove(out.appendedConfigServer);
            if (f != null) {
                pendingConfig.put(out.appendedConfigIndex, f);
            }
        }
        if (out.appendedFinalConfigForJoint && out.appendedConfigIndex > 0 && pendingChangeMembership != null) {
            // 联合配置提交后追加了最终Cnew → 把changeMembership future迁到该Cnew index下，待其提交完成。
            pendingConfig.put(out.appendedConfigIndex, pendingChangeMembership);
            pendingChangeMembership = null;
        }
        if (out.leadershipLost) {
            leaseExpiryNanos = 0L; // 退位：旧term的租约绝不能带入新leadership（防快速再当选时走陈旧快路径读）
            failPending();
        }
        observeTransitions(); // 本步若发生角色转换 → 计数 + INFO日志
    }

    /** 退位时：让所有尚未提交的pending propose及pending ReadIndex读以NotLeaderException失败（避免永久挂起）。 */
    private void failPending() {
        NotLeaderException ex = new NotLeaderException(state.leaderId);
        if (!pendingByIndex.isEmpty()) {
            for (Pending p : pendingByIndex.values()) {
                p.future().completeExceptionally(ex);
            }
            pendingByIndex.clear();
        }
        if (!pendingReads.isEmpty()) {
            for (PendingRead pr : pendingReads) {
                pr.future().completeExceptionally(ex);
            }
            pendingReads.clear();
        }
        // 成员变更：尚未追加CONFIG的add 一律失败；已追加但<b>未提交</b>的CONFIG future也失败。
        // 但<b>已提交</b>（index<=commitIndex）的CONFIG future保留——applyCommitted会把它成功完成
        // （关键：移除自身的leader在Cnew提交后退位，该removeServer应成功，绝不能在此被误判失败）。
        if (!pendingAdd.isEmpty()) {
            for (CompletableFuture<Void> f : pendingAdd.values()) {
                f.completeExceptionally(ex);
            }
            pendingAdd.clear();
        }
        if (!pendingConfig.isEmpty()) {
            pendingConfig.entrySet()
                    .removeIf(
                            entry -> {
                                if (entry.getKey() > state.commitIndex) {
                                    entry.getValue().completeExceptionally(ex);
                                    return true;
                                }
                                return false; // 已提交：留给applyCommitted成功完成
                            }
                    );
        }
        if (pendingChangeMembership != null) {
            // joint尚未过渡到最终Cnew（仍在联合阶段）就丢了leadership → 失败（新leader不延续本次变更，client重试）。
            pendingChangeMembership.completeExceptionally(ex);
            pendingChangeMembership = null;
        }
    }

    /** 提供所有已就绪的ReadIndex读：leadership已确认（confirmContext≤confirmedReadContext）且lastApplied≥readIndex。 */
    private void serveReadyReads() {
        if (pendingReads.isEmpty()) {
            return;
        }
        Iterator<PendingRead> it = pendingReads.iterator();
        while (it.hasNext()) {
            PendingRead pr = it.next();
            if (pr.ticket().confirmContext() <= state.confirmedReadContext && state.lastApplied >= pr.ticket().readIndex()) {
                it.remove();
                if (leaseReadsEnabled && pr.ticket().confirmContext() > 0) {
                    // 慢路径读被quorum确认 → 该次心跳广播时刻的leadership已被证实，据此续约（用SEND时刻，
                    // 安全：follower接收晚于发送，其选举超时晚于send+electionMin，租约span短于此）。
                    leaseExpiryNanos = Math.max(leaseExpiryNanos, pr.broadcastNanos() + leaseSpanNanos());
                }
                pr.serve().run();
            }
        }
    }

    /**
     * 失败所有已过截止时刻的在途propose/线性一致读（以 {@link TimeoutException}），并移出pending。由计时器tick
     * 驱动（leader的HEARTBEAT周期性触发，含停留在少数派分区者）。正常路径请求在毫秒级完成，截止时长（默认30s）
     * 远大于此，故几乎不触发——它只兜底真正卡死的请求，防pending无限堆积（仅调度线程访问，无锁）。
     */
    private void failExpiredClientRequests() {
        if (pendingByIndex.isEmpty() && pendingReads.isEmpty()) {
            return;
        }
        long now = clock.nowNanos();
        Iterator<Map.Entry<Long, Pending>> pit = pendingByIndex.entrySet().iterator();
        while (pit.hasNext()) {
            Pending p = pit.next().getValue();
            if (now >= p.deadlineNanos()) {
                pit.remove();
                metrics.counter("raft.propose.timeout"); // 审计 #15：失败信号可观测
                p.future().completeExceptionally(new TimeoutException("propose timed out before commit"));
            }
        }
        Iterator<PendingRead> rit = pendingReads.iterator();
        while (rit.hasNext()) {
            PendingRead pr = rit.next();
            if (now >= pr.deadlineNanos()) {
                rit.remove();
                metrics.counter("raft.read.timeout"); // 审计 #15
                pr.future().completeExceptionally(new TimeoutException("read timed out before leadership confirmation"));
            }
        }
    }

    private Runnable timerTask(StepResult.TimerType type) {
        return () -> {
            if (stopped) {
                return; // 已stop：丢弃迟到的计时器回调（计时器句柄已在stop()取消，此为共享调度器下的双保险）
            }
            if (type != StepResult.TimerType.HEARTBEAT) {
                // 心跳每~50ms触发会刷屏，故不逐次记录（其效果由各follower侧的appendEntries日志体现）；
                // election/transfer 计时器低频且关键——记录它们能解释"为什么发起选举/放弃转移"。
                log.debug("{} timer tick type={} role={} term={}",
                        id.value(), type, state.role, meta.currentTerm());
            }
            StepResult out = new StepResult();
            switch (type) {
                case ELECTION -> core.onElectionTimeout(state, out);
                case HEARTBEAT -> core.onHeartbeatTimeout(state, out);
                case TRANSFER -> core.onTransferTimeout(state, out); // 转移放弃超时
            }
            applyEffects(out);
            // 计时器路径没有调用方持有的future，applyCommitted抛出的异常会被ScheduledExecutorService默默吞掉
            // （没人检查那个ScheduledFuture）。至少记录下来，否则一个反复失败的commit会让节点静默卡死（见#7）。
            try {
                applyCommitted();
            } catch (RuntimeException e) {
                log.error("applyCommitted failed on {} timer for node {}", type, id.value(), e);
            }
            failExpiredClientRequests(); // 兜底：超时未完成的propose/read以TimeoutException失败（leader心跳tick驱动）
        };
    }

    /**
     * 发送一条出站RPC，并把其响应回调经 {@link #submitIfRunning} 投递回调度线程交给core处理（保持“consensus状态只在调度线程变更”不变量）。
     * 响应为null（超时/失败）时静默丢弃——由心跳/选举计时器自然重试。InstallSnapshot不走此路（见 {@link #startInstall} 的分块发送）。
     */
    private void send(StepResult.OutboundRpc rpc) {
        switch (rpc.kind()) {
            case REQUEST_VOTE -> {
                RequestVoteRequest req = (RequestVoteRequest) rpc.request();
                NodeId target = rpc.target();
                transport.requestVote(target, req, RPC_TIMEOUT)
                        .whenComplete(
                                (resp, err) -> {
                                    if (resp != null) {
                                        submitIfRunning(
                                                () -> {
                                                    StepResult out = new StepResult();
                                                    core.onVoteResponse(state, target, resp, out);
                                                    applyEffects(out);
                                                    applyCommitted();
                                                });
                                    }
                                }
                        );
            }
            case APPEND_ENTRIES -> {
                AppendEntriesRequest req = (AppendEntriesRequest) rpc.request();
                NodeId target = rpc.target();
                // leader知道自己实际复制到了哪条index——不要相信follower上报的整段长度。
                long replicatedThrough = req.getPrevLogIndex() + req.getEntriesCount();
                transport.appendEntries(target, req, RPC_TIMEOUT)
                        .whenComplete(
                                (resp, err) -> {
                                    if (resp != null) {
                                        submitIfRunning(
                                                () -> {
                                                    StepResult out = new StepResult();
                                                    core.onAppendEntriesResponse(state, target, resp, replicatedThrough, out);
                                                    applyEffects(out);
                                                    applyCommitted();
                                                });
                                    } else {
                                        metrics.counter("raft.rpc.timeout"); // 审计#15：复制RPC超时/失败可观测（Micrometer计数线程安全）
                                    }
                                }
                        );
            }
            case INSTALL_SNAPSHOT ->
                // InstallSnapshot不经OutboundRpc发送——core用StepResult.installTargets信号，
                // 由RaftNode分块发送（见startInstall）。此分支不可达。
                    throw new IllegalStateException("INSTALL_SNAPSHOT goes via installTargets, not sends");
        }
    }

    /**
     * apply循环：把 (lastApplied, commitIndex] 区间内的已提交entry依次喂给状态机，并完成对应的propose/成员变更future。
     * 仅在调度线程上运行（apply线程即调度线程），故状态机被单线程独占。每条entry的data +lastApplied + session
     * 经batchSink崩溃原子地落盘；命令级apply异常不卡死循环（推进lastApplied跳过毒丸），
     * 但commit的I/O失败有意向上传播以免把“未落盘”当“已应用”。末尾按需压缩并提供就绪的ReadIndex读。
     */
    private void applyCommitted() {
        while (state.lastApplied < state.commitIndex) {
            long applyStart = System.nanoTime(); // apply计时（实际墙钟，metrics用）
            long idx = state.lastApplied + 1;
            LogEntry entry = logStorage.getEntry(idx);
            WriteBatch batch = batchSink.newBatch();
            Object applyResult = null;
            RuntimeException applyError = null;
            try {
                if (entry.getType() == EntryType.DATA) {
                    ApplyContext ctx = new ApplyContextImpl(idx, entry.getTerm(), batch);
                    try {
                        applyResult = stateMachine.apply(ctx, entry.getData().toByteArray());
                    } catch (RuntimeException e) {
                        // 命令级apply失败（如INCR非整数值）：这是该已提交命令的“结果”，不是节点级故障。
                        // 确定性状态机在所有副本上同样抛出 → 同样跳过 → 仍收敛。绝不能让它卡死apply循环：
                        // 必须推进lastApplied，否则每次tick都重放同一条毒丸entry、永久卡住（apply再不前进）。
                        // 丢弃可能被部分写入的batch（下面不commit）；约定：applyWrite先校验后改batch。
                        applyError = e;
                    }
                }
                // NOOP：无副作用；CONFIG：成员变更应用。
                if (applyError == null) {
                    // 仅在apply成功时提交。commit自身的I/O失败有意向上传播：它必须让lastApplied不前进并重试，
                    // 绝不能把”未落盘”当成”已应用”而跳过（否则丢数据/分叉）。但失败必须可观测——否则节点会每个tick
                    // 重放同一条entry、零进展却看似存活，运维无任何信号（M-review修复：补metric + ERROR日志）。
                    try {
                        batchSink.commit(batch); // engine后端：data + lastApplied + session 崩溃原子地落盘；内存后端no-op
                    } catch (RuntimeException e) {
                        metrics.counter("raft.apply.commit.failed");
                        log.error("apply commit failed at index {}; lastApplied stays {} (will retry next tick)", idx, state.lastApplied, e);
                        throw e; // 有意：不推进lastApplied
                    }
                }
            } finally {
                batch.close();
            }
            state.lastApplied = idx;
            metrics.counter("raft.apply.total");
            metrics.recordTime("raft.apply.latency", System.nanoTime() - applyStart);
            if (log.isDebugEnabled()) {
                log.debug("{} apply idx={} term={} type={} applied={}/commit={}",
                        id.value(), idx, entry.getTerm(), entry.getType(), state.lastApplied, state.commitIndex);
            }
            Pending pending = pendingByIndex.remove(idx);
            if (pending != null) {
                if (entry.getTerm() != pending.term()) {
                    // 该index被其它term的entry占据（leader已被取代）——本propose未提交。
                    pending.future().completeExceptionally(new NotLeaderException(state.leaderId));
                } else if (applyError != null) {
                    pending.future().completeExceptionally(applyError);
                } else {
                    pending.future().complete(new ProposeResult(idx, applyResult));
                }
            }
            if (entry.getType() == EntryType.CONFIG) {
                // 成员变更：该CONFIG entry已提交（且配置早在append时即生效）→ 完成对应的addServer/removeServer future。
                CompletableFuture<Void> cf = pendingConfig.remove(idx);
                if (cf != null) {
                    cf.complete(null);
                }
            }
        }
        maybeCompact();
        serveReadyReads(); // lastApplied推进后可能有ReadIndex读就绪
        driveStorageTick(); // 给存储层（如自研LSM）一个按其FlushPolicy触发的机会；null为no-op
    }

    /**
     * 驱动注入的存储引擎的tick回调。仅在调度线程上调用（保持"单线程使用"不变量）；异常被吞+记录，
     * 避免一个存储层bug把整条Raft事件循环卡死（与 {@code timerTask} 末尾对applyCommitted 的兜底一致）。
     */
    private void driveStorageTick() {
        StorageEngine se = storageEngine;
        if (se == null) {
            return;
        }
        try {
            se.onTick();
        } catch (RuntimeException e) {
            log.error("storage onTick failed for node {}", id.value(), e);
        }
    }

    // ---- snapshot 压缩（apply线程内联）---------------------------------------

    /** apply之后：log自压缩边界起累积过多entry且有新进展时，取快照并截断前缀。 */
    private void maybeCompact() {
        if (state.lastApplied - logStorage.firstLogIndex() + 1 < snapshotThreshold) {
            return; // log还不够长
        }
        if (state.lastApplied <= meta.snapshotMeta().getLastIncludedIndex()) {
            return; // 自上次snapshot起无新进展
        }
        takeSnapshotNow();
    }

    /**
     * 在apply线程上内联取快照（状态机静默 → 一致），<b>先持久化SnapshotMeta（含边界term）再truncatePrefix</b>
     * （崩溃恢复需要边界term；truncatePrefix内部持久化firstLogIndex）。绝不越过lastApplied：snapIndex即
     * lastApplied，只丢弃≤ snapIndex的已应用entry。状态机数据本身已由apply循环持久化，故截断是安全的。
     */
    private void takeSnapshotNow() {
        long snapIndex = state.lastApplied;
        long snapTerm = logStorage.termAt(snapIndex);
        ByteArraySnapshotWriter w = new ByteArraySnapshotWriter();
        stateMachine.takeSnapshot(w);
        byte[] bytes = w.toByteArray();
        SnapshotMeta sm = SnapshotMeta.newBuilder()
                .setLastIncludedIndex(snapIndex)
                .setLastIncludedTerm(snapTerm)
                .setConfiguration(core.configForSnapshot(snapIndex)) // 内嵌快照边界处生效的成员配置
                .build();
        if (snapIndex > meta.snapshotMeta().getLastIncludedIndex()) {
            meta.setSnapshotMeta(sm); // 顺序关键：先meta
            logStorage.truncatePrefix(snapIndex + 1); // 再压缩
        }
        this.snapshotBytes = bytes;
        this.localSnapshotMeta = sm;
    }

    /** 发送install前确保有可发送的snapshot字节（重启后字节为内存态、会丢，按需重建）。 */
    private void ensureSnapshot() {
        if (snapshotBytes == null) {
            takeSnapshotNow();
        }
    }

    // ---- InstallSnapshot 发送（leader侧，分块）-------------------------------

    private void startInstall(NodeId peer) {
        ensureSnapshot();
        InstallSend s = installs.get(peer);
        if (s == null || !sameMeta(s.meta, localSnapshotMeta)) {
            s = new InstallSend(snapshotBytes, localSnapshotMeta);
            installs.put(peer, s);
        }
        // 每次心跳都重发当前offset的块（不靠inFlight跳过）：被静默丢弃的发送（分区）其响应future可能永不
        // 完成、令inFlight永久卡死、愈合后再不重试；靠心跳作为重试tick即可续传（follower幂等处理重复块），
        // 生产环境亦更健壮（重试周期=心跳间隔，快于RPC超时）。
        sendInstallChunk(peer, s);
    }

    private void sendInstallChunk(NodeId peer, InstallSend s) {
        int len = (int) Math.min(INSTALL_CHUNK_BYTES, s.bytes.length - s.offset);
        boolean done = s.offset + len >= s.bytes.length;
        InstallSnapshotRequest req = InstallSnapshotRequest.newBuilder()
                .setTerm(meta.currentTerm())
                .setLeaderId(id.value())
                .setMeta(s.meta)
                .setOffset(s.offset)
                .setData(ByteString.copyFrom(s.bytes, (int) s.offset, len))
                .setDone(done)
                .build();
        s.inFlight = true;
        transport.installSnapshot(peer, req, RPC_TIMEOUT)
                .whenComplete(
                        (resp, err) ->
                                submitIfRunning(
                                        () -> {
                                            if (resp != null) {
                                                onInstallResponse(peer, resp, s, done);
                                            } else if (installs.get(peer) == s) {
                                                s.inFlight = false; // 超时：下次心跳重试
                                            }
                                        }
                                )
                );
    }

    private void onInstallResponse(NodeId peer, InstallSnapshotResponse resp, InstallSend sent, boolean wasDone) {
        StepResult out = new StepResult();
        // 完成必须由follower实际已存字节（bytesStored）确认，而非”leader发的是最后一块”（wasDone）：重启/乱序的
        // follower会对最后一块回bytesStored < total（它其实一字节都没装——见receiveInstallChunk的乱序丢弃）。
        // 若只看wasDone，core会把该peer的matchIndex虚增到snapshot边界、甚至提升一个根本没有数据的learner
        // （破坏State Machine Safety）。故以complete同时驱动core决策与本地”移除 vs 续传”——未装全则从其已存offset重传。
        boolean complete = wasDone && resp.getBytesStored() >= sent.bytes.length;
        core.onInstallSnapshotResponse(state, peer, resp, sent.meta.getLastIncludedIndex(), complete, out);
        // 仅当响应对应”当前未被取代的”InstallSend（按实例身份，而非sameMeta——同index不同字节会被误判为续传）
        // 时才改其offset/inFlight：否则一条迟到的旧响应会把新传输的offset钉死在过期值上，使其再不前进。
        if (installs.get(peer) == sent) {
            if (complete) {
                installs.remove(peer); // 安装确认完成（或已退位）：core已恢复常规复制
            } else {
                sent.inFlight = false;
                if (state.role == Role.LEADER && meta.currentTerm() == resp.getTerm()) {
                    sent.offset = resp.getBytesStored(); // 按follower已存offset续传（含”发了最后一块但未装全”的回退重传）
                    if (sent.offset < sent.bytes.length) {
                        sendInstallChunk(peer, sent);
                    }
                }
            }
        }
        applyEffects(out);
        applyCommitted();
    }

    // ---- InstallSnapshot接收（follower侧）-----------------------------------

    /** 按offset顺序累积一块；乱序/重传则丢弃并回报当前已存offset，让leader从此续传。返回已存字节数。 */
    private long receiveInstallChunk(InstallSnapshotRequest req) {
        if (req.getOffset() == 0) {
            installRecvBuf = new ByteArrayOutputStream();
        }
        if (installRecvBuf == null || req.getOffset() != installRecvBuf.size()) {
            return installRecvBuf == null ? 0 : installRecvBuf.size();
        }
        byte[] data = req.getData().toByteArray();
        installRecvBuf.write(data, 0, data.length); // ByteArrayOutputStream：不抛IOException
        return installRecvBuf.size();
    }

    /** 收齐后安装：restore SM → 持久化边界meta → reset log（可恢复顺序）。在apply线程上执行。 */
    private void installReceived(SnapshotMeta snap) {
        byte[] bytes = installRecvBuf.toByteArray();
        stateMachine.restoreSnapshot(new ByteArraySnapshotReader(bytes));
        meta.setSnapshotMeta(snap);
        logStorage.reset(snap.getLastIncludedIndex() + 1);
        core.refreshConfiguration(state); // log被reset清空 → 从snapshot内嵌config重算生效membership
        transport.updatePeers(core.knownEndpoints()); // snapshot内嵌config的endpoint → 刷新传输层peer表
        this.snapshotBytes = bytes; // 缓存以便再转发给其它lagging follower
        this.localSnapshotMeta = snap;
        this.installRecvBuf = null;
    }

    private static boolean sameMeta(SnapshotMeta a, SnapshotMeta b) {
        return a.getLastIncludedIndex() == b.getLastIncludedIndex();
    }
}
