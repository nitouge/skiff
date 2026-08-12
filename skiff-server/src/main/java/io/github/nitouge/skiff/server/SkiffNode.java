package io.github.nitouge.skiff.server;

import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.common.time.SingleThreadRaftScheduler;
import io.github.nitouge.skiff.common.time.SystemClock;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.rpc.NettyRaftServer;
import io.github.nitouge.skiff.rpc.NettyRaftTransport;
import io.github.nitouge.skiff.server.admin.AdminServer;
import io.github.nitouge.skiff.server.resp.RespServer;
import io.github.nitouge.skiff.statemachine.EngineApplyBatchSink;
import io.github.nitouge.skiff.statemachine.KvCommandService;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageEngineFactory;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.raft.StorageRaftLog;
import io.github.nitouge.skiff.storage.raft.StorageRaftMeta;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 顶层服务器节点 + 生命周期拥有者（完整接线层）。按启动顺序装配并拥有：可插拔<b>存储引擎</b>（由
 * {@code node.storageEngine=rocksdb|lsm} 经 {@link StorageEngineFactory} 选择——配置翻转、Raft零改动在此落地）、
 * Raft log/meta适配器、{@link KvStateMachine}、{@link NettyRaftTransport} + {@link RaftNode}（崩溃原子apply sink）、
 * 入站RPC的 {@link NettyRaftServer}、客户端 {@link RespServer}（RESP2/3，端口由配置）；并注入Micrometer指标。
 * {@link #stop()} 按相反顺序干净关闭（优雅关闭）。
 */
public final class SkiffNode implements AutoCloseable {

    public enum State {
        NEW,
        STARTING,
        RUNNING,
        STOPPING,
        TERMINATED
    }

    private static final Logger log = LoggerFactory.getLogger(SkiffNode.class);

    private final NodeConfig config;
    // 生命周期状态。start/stop用synchronized串行化；用AtomicReference让state()读访问可无锁安全发布。
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);

    // 装配出的组件（在start时创建；stop时按反序关闭）。
    /** 可插拔存储引擎（rocksdb/lsm），承载Raft log、meta、状态机数据，节点内全局唯一实例。 */
    private StorageEngine engine;

    /** Raft节点间通信的Netty客户端传输层，负责向peer发送投票/AppendEntries/快照等RPC。 */
    private NettyRaftTransport transport;

    /** Raft节点间通信的Netty服务端，监听raftPort接收peer发来的RPC请求并分派给raftNode处理。 */
    private NettyRaftServer rpcServer;

    /** Raft共识核心：选举、日志复制、成员变更、快照，驱动状态机apply。 */
    private RaftNode raftNode;

    /** RESP协议前端（兼容Redis客户端），接收客户端读写命令并转发给Raft层propose/query。 */
    private RespServer respServer;

    /** 轻量HTTP管理端点（健康检查、指标导出、集群信息），供运维/LB探活。 */
    private AdminServer adminServer;

    /** Micrometer指标注册表，收集Raft和存储层运行时指标（可对接Prometheus/JMX等后端）。 */
    private MeterRegistry metricsRegistry;

    public SkiffNode(NodeConfig config) {
        this.config = config;
    }

    /**
     * 按依赖顺序装配并启动全部组件。只能从 {@link State#NEW} 调用一次；任一步抛异常则回滚已建组件并转入
     * {@link State#TERMINATED}（不可重试启动）。
     */
    public synchronized void start() {
        if (!state.compareAndSet(State.NEW, State.STARTING)) {
            throw new IllegalStateException("cannot start node " + config.selfId() + " from " + state.get());
        }
        int raftPort = config.cluster().endpointOf(config.selfId()).port();
        log.info("node {} starting (engine={}, dataDir={}, raftPort={}, respPort={}, adminPort={}, "
                        + "raftTiming heartbeat={}ms election=[{}ms,{}ms], quorum={}/{})",
                config.selfId(), config.storageEngine(), config.dataDir(),
                raftPort, config.respPort(), config.adminPort(),
                config.raftTiming().heartbeatNanos() / 1_000_000L,
                config.raftTiming().electionMinNanos() / 1_000_000L,
                config.raftTiming().electionMaxNanos() / 1_000_000L,
                config.cluster().quorum(), config.cluster().size());

        try {
            engine = openEngine();
            StorageRaftMeta meta = new StorageRaftMeta(engine);
            StorageRaftLog raftLog = new StorageRaftLog(engine, meta);
            KvStateMachine sm = new KvStateMachine(engine);

            transport = new NettyRaftTransport(config.selfId(), config.cluster());
            // join=true以空bootstrap启动，待leader经成员变更纳入
            raftNode = new RaftNode(
                    config.selfId(),
                    config.cluster(),
                    raftLog,
                    meta,
                    sm,
                    transport,
                    new SingleThreadRaftScheduler(config.selfId().value()),
                    SystemClock.INSTANCE,
                    config.raftTiming(),
                    config.selfId().value().hashCode(),
                    new EngineApplyBatchSink(engine),
                    config.join()
            );
            metricsRegistry = new SimpleMeterRegistry(); // 可换成Prometheus/JMX等后端
            MicrometerMetrics metrics = new MicrometerMetrics(metricsRegistry);
            raftNode.setMetrics(metrics);
            engine.setMetrics(metrics); // 经StorageEngine SPI统一注入（rocksdb/lsm皆有存储指标，无instanceof）
            raftNode.setStorageEngine(engine); // 让apply循环末尾驱动storage.onTick()（LSM的FlushPolicy入口；RocksDB默认no-op）

            rpcServer = new NettyRaftServer(raftPort, raftNode, new KvCommandService(raftNode, sm));
            respServer = new RespServer(config.respPort(), raftNode, sm, config.respPeers());

            rpcServer.start(); // 先起入站RPC（接收peer的投票/复制）
            respServer.start(); // 再起客户端前端
            raftNode.start(); // 最后起共识（开始选举/复制）

            // AdminServer在raftNode.start()之后:onLoop()的调度线程已在跑;在RUNNING前起→healthz立刻可
            adminServer = new AdminServer(config.adminPort(), raftNode, config.selfId(), config.cluster(),
                    config.respPeers(), metricsRegistry, this);
            adminServer.start();

            state.set(State.RUNNING);
            log.info("node {} RUNNING (resp on :{}, admin on :{})", config.selfId(), config.respPort(), adminServer.boundPort());
        } catch (RuntimeException e) {
            stopComponents(); // 部分启动失败：清理已建组件，避免泄漏
            state.set(State.TERMINATED);
            throw e;
        }
    }

    /** 幂等关闭：已 {@link State#TERMINATED} 或仍 {@link State#NEW}（未装配任何组件）直接返回。 */
    public synchronized void stop() {
        State current = state.get();
        if (current == State.TERMINATED) {
            return;
        }
        if (current == State.NEW) {
            state.set(State.TERMINATED);
            return;
        }
        state.set(State.STOPPING);
        log.info("node {} stopping", config.selfId());
        stopComponents();
        state.set(State.TERMINATED);
        log.info("node {} TERMINATED", config.selfId());
    }

    /**
     * 关闭已装配组件（null-safe，供正常停止 + 部分启动失败清理共用）。先关客户端前端 {@link RespServer}（停止接收
     * 新命令），再停共识 {@link RaftNode}（其stop()会失败所有在途future，让仍连着的客户端立刻收到错误而非挂起），
     * 之后才拆入站RPC/传输/指标/存储引擎——避免"共识已拆、前端仍在收命令"的窗口。
     */
    private void stopComponents() {
        // AdminServer先停:探针立刻收到503,LB停止转发;再拆客户端前端→共识→RPC,见该方法Javadoc的关闭顺序理由
        if (adminServer != null) {
            adminServer.close();
        }
        if (respServer != null) {
            respServer.close();
        }
        if (raftNode != null) {
            raftNode.stop();
        }
        if (rpcServer != null) {
            rpcServer.close();
        }
        if (transport != null) {
            transport.close();
        }
        if (metricsRegistry != null) {
            metricsRegistry.close();
        }
        if (engine != null) {
            engine.close();
        }
    }

    private StorageEngine openEngine() {
        StorageEngineFactory factory = ServiceLoader.load(StorageEngineFactory.class)
                .stream()
                .map(ServiceLoader.Provider::get)
                .filter(f -> f.name().equals(config.storageEngine()))
                .findFirst()
                .orElseThrow(
                        () -> new IllegalArgumentException(
                                "unknown storage engine: " + config.storageEngine() + " (expected rocksdb or lsm)"
                        )
                );
        return factory.create(StorageOptions.createAt(config.dataDir()));
    }

    @Override
    public void close() {
        stop();
    }

    public State state() {
        return state.get();
    }

    public NodeId id() {
        return config.selfId();
    }

    public NodeConfig config() {
        return config;
    }

    /** 底层 {@link RaftNode}（start前为 {@code null}）。 */
    public RaftNode raftNode() {
        return raftNode;
    }

    /** 本节点的指标注册表（start后可用；供health/dashboard读取）。 */
    public MeterRegistry metrics() {
        return metricsRegistry;
    }
}
