package io.github.nitouge.skiff.server.admin;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.server.SkiffNode;
import io.github.nitouge.skiff.server.resp.RespServer;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * 轻量HTTP管理端点：{@code /leader}、{@code /status}、{@code /healthz}、{@code /metrics}。
 * 仅供运维/调试；不参与共识路径。
 *
 * <p>所有对 {@link RaftNode} 的读访问都经 {@link RaftNode#onLoop(Supplier)} 在调度线程上取
 * 快照（role/term/leaderId/log indices同源），避免主线程直读时与调度线程并发更新产生撕裂快照
 * （如选举瞬间 {@code role==LEADER} 但 {@code term} 尚未推进，或反之）。
 *
 * <p>{@code /metrics} 从 {@link MeterRegistry} 拉取meter并手写为文本行：调试用、轻量，
 * 不引Prometheus依赖（当前非目标；若需标准exposition可后续替换本方法并加registry）。
 *
 * <p>生命周期：{@link #start()} 失败时释放已分配资源（与 {@link RespServer} 同模式）。
 * {@link #close()} 幂等。
 */
public final class AdminServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AdminServer.class);

    /** close()时给内部executor上活跃请求的最长收尾秒数。 */
    private static final int STOP_GRACE_SECONDS = 3;

    /** 监听端口（0则由OS分配）。 */
    private final int port;

    /** Raft共识节点：读取leader/term/commitIndex等运行时状态（经onLoop调度线程快照取值）。 */
    private final RaftNode raftNode;

    /** 本节点身份标识，用于日志和响应体中标记自身。 */
    private final NodeId selfId;

    /** Bootstrap集群配置（peer列表），用于/status展示成员信息。 */
    private final ClusterConfig cluster;

    /** 节点id → RESP监听地址映射；供/leader端点返回leader的RESP连接地址（允许为空）。 */
    private final Map<NodeId, Endpoint> respPeers;

    /** Micrometer指标注册表，/metrics端点从中拉取meter并格式化为文本行。 */
    private final MeterRegistry registry;

    /** 顶层SkiffNode引用，/healthz据此读取生命周期状态（RUNNING/STOPPING等）。 */
    private final SkiffNode owner;

    private HttpServer server;

    private volatile boolean closed;

    public AdminServer(int port,
                       RaftNode raftNode,
                       NodeId selfId,
                       ClusterConfig cluster,
                       Map<NodeId, Endpoint> respPeers,
                       MeterRegistry registry,
                       SkiffNode owner) {
        this.port = port;
        this.raftNode = raftNode;
        this.selfId = selfId;
        this.cluster = cluster;
        this.respPeers = respPeers == null ? Map.of() : respPeers;
        this.registry = registry;
        this.owner = owner;
    }

    public void start() {
        try {
            server = HttpServer.create(new InetSocketAddress(port), 0);
            server.createContext("/", this::dispatch); // 单context派发,路由在dispatch内处理
            server.start(); // 默认内部executor;admin流量极低,无须自建线程池/限流
            log.info("AdminServer bound on port {} (node={})", server.getAddress().getPort(), selfId.value());
        } catch (IOException e) {
            close(); // bind失败:清理已建server(与RespServer一致)
            throw new IllegalStateException("failed binding admin port " + port, e);
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    /** 实际绑定的端口(传入0时由OS分配);供测试用。 */
    public int boundPort() {
        if (server == null) {
            throw new IllegalStateException("admin server not started");
        }
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (server != null) {
            server.stop(STOP_GRACE_SECONDS); // 立即停acceptor,活跃请求最多收尾STOP_GRACE_SECONDS
        }
        log.info("AdminServer closed (node={})", selfId.value());
    }

    // ---- 路由 ---------------------------------------------------------------

    private void dispatch(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
                writeJson(ex, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            switch (ex.getRequestURI().getPath()) {
                case "/leader" -> writeJson(ex, 200, renderLeader());
                case "/status" -> writeJson(ex, 200, renderStatus());
                case "/healthz" -> writeHealthz(ex);
                case "/metrics" -> writeMetrics(ex);
                case "/" -> writeJson(ex, 200, renderIndex());
                default -> writeJson(ex, 404, "{\"error\":\"not found\"}");
            }
        } catch (RuntimeException e) {
            // 处理内未捕获异常 → 500(带截断message),而非HttpServer默认空500
            log.warn("admin dispatch error for {} {}: {}", ex.getRequestMethod(), ex.getRequestURI(), e.toString());
            try {
                writeJson(ex, 500, new AdminJson().startObject().field("error", truncate(e)).endObject().toJson());
            } catch (IOException ignore) {
                // 客户端已断开
            }
        } finally {
            ex.close();
        }
    }

    private String renderIndex() {
        return new AdminJson()
                .startObject()
                .field("node", selfId.value())
                .field("endpoints", "/leader /status /healthz /metrics")
                .endObject()
                .toJson();
    }

    private String renderLeader() {
        // 一次onLoop取role + leaderId:避免两次读之间发生选举导致不一致
        LeaderSnap snap = raftNode.onLoop(() -> new LeaderSnap(raftNode.role(), raftNode.leaderId())).join();
        Endpoint leaderResp = snap.leaderId() == null ? null : respPeers.get(snap.leaderId());
        return new AdminJson()
                .startObject()
                .field("self", selfId.value())
                .field("role", snap.role().name())
                .field("leaderId", snap.leaderId() == null ? null : snap.leaderId().value())
                .field("leaderResp", leaderResp == null ? null : leaderResp.toString())
                .endObject()
                .toJson();
    }

    private String renderStatus() {
        // 一次onLoop拍全部读字段的一致快照(调度线程同一逻辑点)
        StatusSnap s = raftNode.onLoop(() -> new StatusSnap(
                raftNode.role(),
                raftNode.currentTerm(),
                raftNode.leaderId(),
                raftNode.commitIndex(),
                raftNode.lastApplied(),
                raftNode.firstLogIndex(),
                raftNode.lastLogIndex(),
                raftNode.currentVoters())).join();
        return new AdminJson()
                .startObject()
                .field("self", selfId.value())
                .field("role", s.role().name())
                .numberField("term", s.term())
                .field("leaderId", s.leaderId() == null ? null : s.leaderId().value())
                .numberField("commitIndex", s.commitIndex())
                .numberField("lastApplied", s.lastApplied())
                .numberField("firstLogIndex", s.firstLogIndex())
                .numberField("lastLogIndex", s.lastLogIndex())
                .stringArrayField("voters", s.voters().stream().map(NodeId::value).toList())
                .numberField("quorum", s.voters().size() / 2 + 1) // 按当前实际成员数;joint期voters=old∪new
                .numberField("clusterSize", s.voters().size())
                .rawField("peers", renderPeers())
                .endObject()
                .toJson();
    }

    /** 拼 {@code [{"id":...,"raft":...,"resp":...}, ...]} 字面量:AdminJson无对象数组API,手工拼接。 */
    private String renderPeers() {
        StringBuilder sb = new StringBuilder(96);
        sb.append('[');
        boolean first = true;
        for (Map.Entry<NodeId, Endpoint> peer : cluster.peers().entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            Endpoint resp = respPeers.get(peer.getKey());
            sb.append(new AdminJson()
                    .startObject()
                    .field("id", peer.getKey().value())
                    .field("raft", peer.getValue().toString())
                    .field("resp", resp == null ? null : resp.toString())
                    .endObject()
                    .toJson());
        }
        return sb.append(']').toString();
    }

    private void writeHealthz(HttpExchange ex) throws IOException {
        SkiffNode.State st = owner.state();
        int code = st == SkiffNode.State.RUNNING ? 200 : 503; // 非RUNNING → 503让LB停止转发
        writeJson(ex, code, new AdminJson().startObject().field("state", st.name()).endObject().toJson());
    }

    private void writeMetrics(HttpExchange ex) throws IOException {
        // 手写文本:每行"name_stat value";调试用,不严格遵循Prometheus exposition
        StringBuilder sb = new StringBuilder(1024);
        for (Meter m : registry.getMeters()) {
            String name = m.getId().getName().replace('.', '_');
            for (Measurement meas : m.measure()) {
                sb.append(name).append('_').append(meas.getStatistic().getTagValueRepresentation())
                        .append(' ').append(format(meas.getValue())).append('\n');
            }
        }
        byte[] body = sb.toString().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
        ex.sendResponseHeaders(200, body.length == 0 ? -1 : body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    // ---- 辅助 ---------------------------------------------------------------

    /** 浮点整数值不带小数点(计数器/gauge更好读)。 */
    private static String format(double v) {
        if (!Double.isInfinite(v) && v == Math.floor(v)) {
            return Long.toString((long) v);
        }
        return Double.toString(v);
    }

    /** 异常message截断(防超长堆栈撑爆响应);JSON转义由AdminJson.field负责。 */
    private static String truncate(Throwable t) {
        String msg = t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
        return msg.length() > 200 ? msg.substring(0, 200) + "..." : msg;
    }

    private static void writeJson(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(code, bytes.length == 0 ? -1 : bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    // ---- 快照值对象(仅在调度线程上构造) ------------------------------

    private record LeaderSnap(Role role, NodeId leaderId) {
    }

    private record StatusSnap(Role role,
                              long term,
                              NodeId leaderId,
                              long commitIndex,
                              long lastApplied,
                              long firstLogIndex,
                              long lastLogIndex,
                              List<NodeId> voters) {
    }
}
