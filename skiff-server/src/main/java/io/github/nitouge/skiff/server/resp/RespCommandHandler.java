package io.github.nitouge.skiff.server.resp;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.NotLeaderException;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftNode.ProposeResult;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * RESP命令派发与执行。
 *
 * <p>每个连接对应一个Handler实例，维护连接级会话（{@code client_id}）及单调递增的
 * {@code request_id}，用于状态机实现at-most-once去重。
 *
 * <ul>
 *   <li><b>写命令</b>（SET、SETNX、DEL、INCR、MSET）：提交至
 *       {@link RaftNode#proposeForResult}，待日志提交并应用到状态机后返回执行结果。
 *       非Leader节点返回 {@link NotLeaderException}，编码为 {@code -MOVED} 响应。
 *
 *   <li><b>读命令</b>（GET、EXISTS、MGET）：通过线性一致读（ReadIndex）确认当前
 *       Leader身份并等待状态机追平后执行本地读取。非Leader节点返回
 *       {@link NotLeaderException}，编码为 {@code -MOVED} 响应。
 *
 *   <li><b>本地命令</b>（PING、ECHO、INFO、COMMAND、QUIT）：不经过Raft，
 *       直接在本地处理并返回结果。
 * </ul>
 *
 * <p>响应在对应Future完成后通过 {@link Channel#writeAndFlush(Object)} 异步写回。Netty保证跨线程写操作安全。
 *
 * <p><b>限制：</b>当前实现未保证同一连接内Pipeline写命令的响应顺序；多个并发写请求的响应顺序可能与请求顺序不同。
 * 默认请求-应答模式（如redis-cli、Jedis、Lettuce）不受影响。
 */
public final class RespCommandHandler extends SimpleChannelInboundHandler<RespCommand> {

    private static final Logger log = LoggerFactory.getLogger(RespCommandHandler.class);

    private final RaftNode node;
    private final KvStateMachine stateMachine;
    private final Map<NodeId, Endpoint> respEndpoints;
    private final String clientId; // 连接级会话标识，与requestId一起构成状态机去重键 (client_id, request_id)
    private final AtomicLong requestId = new AtomicLong(); // 每个写命令自增一次，单调；用于at-most-once去重

    public RespCommandHandler(RaftNode node, KvStateMachine stateMachine,
                              Map<NodeId, Endpoint> respEndpoints, String clientId) {
        this.node = node;
        this.stateMachine = stateMachine;
        this.respEndpoints = respEndpoints;
        this.clientId = clientId;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        log.debug("resp client connected: {} (id={})", ctx.channel().remoteAddress(), clientId);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        log.debug("resp client disconnected: {} (id={})", ctx.channel().remoteAddress(), clientId);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RespCommand cmd) {
        if (log.isDebugEnabled()) {
            log.debug("resp cmd {} argc={} (id={})", cmd.name(), cmd.argc(), clientId);
        }
        try {
            dispatch(ctx, cmd);
        } catch (RuntimeException e) {
            log.debug("resp cmd {} failed (id={}): {}", cmd.name(), clientId, e.toString());
            reply(ctx, RespValue.error("ERR " + e.getMessage()));
        }
    }

    private void dispatch(ChannelHandlerContext ctx, RespCommand cmd) {
        switch (cmd.name()) {
            case "PING" -> ping(ctx, cmd);
            case "ECHO" -> reply(ctx, cmd.argc() == 1 ? RespValue.bulk(cmd.arg(1)) : wrongArgs("ECHO"));
            case "HELLO" -> hello(ctx, cmd);
            case "INFO" -> info(ctx);
            case "COMMAND" -> reply(ctx, RespValue.array(List.of())); // redis-cli连接时探测，回空表即可
            case "QUIT" -> ctx.writeAndFlush(RespValue.ok()).addListener(ChannelFutureListener.CLOSE);
            case "GET" -> get(ctx, cmd);
            case "EXISTS" -> exists(ctx, cmd);
            case "MGET" -> mget(ctx, cmd);
            case "SET" -> set(ctx, cmd);
            case "SETNX" -> setnx(ctx, cmd);
            case "INCR" -> incr(ctx, cmd);
            case "DEL" -> del(ctx, cmd);
            case "MSET" -> mset(ctx, cmd);
            case "ADDNODE" -> addNode(ctx, cmd); // 管理命令：运行时增减成员
            case "REMOVENODE" -> removeNode(ctx, cmd);
            case "MEMBERS" -> members(ctx);
            default -> reply(ctx, RespValue.error("ERR unknown command '" + cmd.name() + "'"));
        }
    }

    // ---- 本地命令 ------------------------------------------------------------

    private void ping(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() == 0) {
            reply(ctx, RespValue.pong());
        } else if (cmd.argc() == 1) {
            reply(ctx, RespValue.bulk(cmd.arg(1)));
        } else {
            reply(ctx, wrongArgs("PING"));
        }
    }

    /**
     * RESP3协商：{@code HELLO [protover]}。{@code HELLO}/{@code HELLO 2} 维持RESP2；{@code HELLO 3} 把本
     * 连接切到RESP3（影响后续nil/map编码）。回复服务端属性map（RESP2下退化为扁平数组）。非2/3 → {@code NOPROTO}。
     */
    private void hello(ChannelHandlerContext ctx, RespCommand cmd) {
        int proto = 2;
        if (cmd.argc() >= 1) {
            try {
                proto = Integer.parseInt(new String(cmd.arg(1), StandardCharsets.ISO_8859_1));
            } catch (NumberFormatException e) {
                reply(ctx, RespValue.error("NOPROTO unsupported protocol version"));
                return;
            }
            if (proto != 2 && proto != 3) {
                reply(ctx, RespValue.error("NOPROTO unsupported protocol version"));
                return;
            }
        }
        final int negotiated = proto;
        if (negotiated == 3) {
            RespResponseEncoder enc = ctx.pipeline().get(RespResponseEncoder.class);
            if (enc != null) {
                enc.setResp3(true); // 后续回复用RESP3编码（含本HELLO的map）
            }
        }
        node.onLoop(
                        () -> RespValue.map(
                                List.of(
                                        sbulk("server"), sbulk("skiff"),
                                        sbulk("version"), sbulk("0.1.0"),
                                        sbulk("proto"), RespValue.integer(negotiated),
                                        sbulk("id"), RespValue.integer(0),
                                        sbulk("mode"), sbulk("cluster"),
                                        sbulk("role"), sbulk(node.role() == Role.LEADER ? "master" : "replica"),
                                        sbulk("modules"), RespValue.array(List.of())
                                )
                        )
                )
                .whenComplete((resp, err) -> writeAsync(ctx, resp, err));
    }

    private static RespValue sbulk(String s) {
        return RespValue.bulk(s.getBytes(StandardCharsets.UTF_8));
    }

    private void info(ChannelHandlerContext ctx) {
        node.onLoop(
                        () -> {
                            Role role = node.role();
                            NodeId leader = node.leaderId();
                            String body = "# Server\r\nskiff_version:0.1.0\r\n"
                                    + "# Cluster\r\n"
                                    + "node_id:" + node.id().value() + "\r\n"
                                    + "role:" + role.name().toLowerCase() + "\r\n"
                                    + "leader_id:" + (leader == null ? "" : leader.value()) + "\r\n";
                            return RespValue.bulk(body.getBytes(StandardCharsets.UTF_8));
                        }
                )
                .whenComplete((resp, err) -> writeAsync(ctx, resp, err));
    }

    // ---- 读（leader本地）----------------------------------------------------

    private void get(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() != 1) {
            reply(ctx, wrongArgs("GET"));
            return;
        }
        byte[] key = cmd.arg(1);
        linearizableRead(
                ctx,
                () -> stateMachine.get(key).map(RespValue::bulk).orElse(RespValue.nil()));
    }

    private void exists(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() < 1) {
            reply(ctx, wrongArgs("EXISTS"));
            return;
        }
        linearizableRead(
                ctx,
                () -> {
                    long present = 0;
                    for (int i = 1; i < cmd.args().size(); i++) {
                        if (stateMachine.get(cmd.arg(i)).isPresent()) {
                            present++;
                        }
                    }
                    return RespValue.integer(present);
                });
    }

    private void mget(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() < 1) {
            reply(ctx, wrongArgs("MGET"));
            return;
        }
        linearizableRead(
                ctx,
                () -> {
                    List<RespValue> items = new ArrayList<>(cmd.argc());
                    for (int i = 1; i < cmd.args().size(); i++) {
                        items.add(stateMachine.get(cmd.arg(i)).map(RespValue::bulk).orElse(RespValue.nil()));
                    }
                    return RespValue.array(items);
                });
    }

    /** 线性一致读（ReadIndex）：确认leadership + 状态追平后执行 {@code read} 并回复；非leader → {@code -MOVED}。 */
    private void linearizableRead(ChannelHandlerContext ctx, java.util.function.Supplier<RespValue> read) {
        // node.read非leader以NotLeaderException失败 -> writeAsync/errorFor映射为 -MOVED。
        node.read(read).whenComplete((resp, err) -> writeAsync(ctx, resp, err));
    }

    // ---- 写（经Raft propose）------------------------------------------------

    private void set(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() != 2) {
            reply(ctx, wrongArgs("SET"));
            return;
        }
        node.proposeForResult(kv(KvOp.SET, cmd.arg(1), cmd.arg(2)))
                .whenComplete((res, err) -> writeAsync(ctx, err == null ? RespValue.ok() : null, err));
    }

    private void setnx(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() != 2) {
            reply(ctx, wrongArgs("SETNX"));
            return;
        }
        node.proposeForResult(kv(KvOp.SETNX, cmd.arg(1), cmd.arg(2)))
                .whenComplete((res, err) -> writeAsync(ctx, err == null ? RespValue.integer(asLong(res.value())) : null, err));
    }

    private void incr(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() != 1) {
            reply(ctx, wrongArgs("INCR"));
            return;
        }
        node.proposeForResult(kv(KvOp.INCR, cmd.arg(1), null))
                .whenComplete((res, err) -> writeAsync(ctx, err == null ? RespValue.integer(asLong(res.value())) : null, err));
    }

    private void del(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() < 1) {
            reply(ctx, wrongArgs("DEL"));
            return;
        }
        List<CompletableFuture<ProposeResult>> futures = new ArrayList<>(cmd.argc());
        for (int i = 1; i < cmd.args().size(); i++) {
            futures.add(node.proposeForResult(kv(KvOp.DEL, cmd.arg(i), null)));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]))
                .whenComplete(
                        (x, err) -> {
                            if (err != null) {
                                writeAsync(ctx, null, err);
                                return;
                            }
                            // 每个key独立propose；汇总各自apply结果（命中删除计1）得DEL总数。
                            long deleted = 0;
                            for (CompletableFuture<ProposeResult> f : futures) {
                                deleted += asLong(f.join().value());
                            }
                            reply(ctx, RespValue.integer(deleted));
                        });
    }

    private void mset(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() < 2 || cmd.argc() % 2 != 0) {
            reply(ctx, wrongArgs("MSET"));
            return;
        }
        List<CompletableFuture<ProposeResult>> futures = new ArrayList<>(cmd.argc() / 2);
        for (int i = 1; i < cmd.args().size(); i += 2) {
            futures.add(node.proposeForResult(kv(KvOp.SET, cmd.arg(i), cmd.arg(i + 1))));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]))
                .whenComplete((x, err) -> writeAsync(ctx, err == null ? RespValue.ok() : null, err));
    }

    // ---- 集群管理（运行时成员变更）-------------------------------------

    /**
     * {@code ADDNODE <id> <host> <port>}：把一个运行时启动的节点加入集群（仅leader；先以learner追赶、追平后提升为voter）。
     * endpoint写入复制的 {@code CONFIG}，故全体（含未来的新leader）都能路由到它。
     * future在提升CONFIG提交后完成 → 回 {@code +OK}；非leader → {@code -MOVED} 重定向到leader。
     */
    private void addNode(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() != 3) {
            reply(ctx, wrongArgs("ADDNODE"));
            return;
        }
        NodeId id;
        Endpoint ep;
        try {
            id = NodeId.of(new String(cmd.arg(1), StandardCharsets.UTF_8));
            int port = Integer.parseInt(new String(cmd.arg(3), StandardCharsets.UTF_8).trim());
            ep = new Endpoint(new String(cmd.arg(2), StandardCharsets.UTF_8).trim(), port);
        } catch (RuntimeException e) {
            reply(ctx, RespValue.error("ERR invalid ADDNODE args (expected: ADDNODE id host port): " + e.getMessage()));
            return;
        }
        node.addServer(id, ep).whenComplete((v, err) -> {
            if (err == null) {
                log.info("ADDNODE {} ({}) committed", id, ep);
            } else {
                log.info("ADDNODE {} ({}) failed: {}", id, ep, err.toString());
            }
            writeAsync(ctx, err == null ? RespValue.ok() : null, err);
        });
    }

    /** {@code REMOVENODE <id>}：把一个投票者移出集群（仅leader）。future在移除CONFIG提交后完成 → {@code +OK}；非 leader → {@code -MOVED}。 */
    private void removeNode(ChannelHandlerContext ctx, RespCommand cmd) {
        if (cmd.argc() != 1) {
            reply(ctx, wrongArgs("REMOVENODE"));
            return;
        }
        NodeId id = NodeId.of(new String(cmd.arg(1), StandardCharsets.UTF_8).trim());
        node.removeServer(id).whenComplete((v, err) -> {
            if (err == null) {
                log.info("REMOVENODE {} committed", id);
            } else {
                log.info("REMOVENODE {} failed: {}", id, err.toString());
            }
            writeAsync(ctx, err == null ? RespValue.ok() : null, err);
        });
    }

    /** {@code MEMBERS}：返回当前生效配置的投票者id数组（在调度线程上读取，故与commit一致）。 */
    private void members(ChannelHandlerContext ctx) {
        node.onLoop(
                        () -> {
                            List<RespValue> ids = new ArrayList<>();
                            for (NodeId v : node.currentVoters()) {
                                ids.add(RespValue.bulk(v.value().getBytes(StandardCharsets.UTF_8)));
                            }
                            return RespValue.array(ids);
                        }
                )
                .whenComplete((resp, err) -> writeAsync(ctx, resp, err));
    }

    // ---- helpers -------------------------------------------------------------

    private byte[] kv(KvOp op, byte[] key, byte[] value) {
        KvCommand.Builder b = KvCommand.newBuilder()
                .setOp(op)
                .setKey(ByteString.copyFrom(key))
                .setClientId(clientId)
                .setRequestId(requestId.incrementAndGet());
        if (value != null) {
            b.setValue(ByteString.copyFrom(value));
        }
        return b.build().toByteArray();
    }

    // 状态机把SETNX/INCR/DEL的整型结果以ASCII十进制字节返回；ISO-8859-1对这些字节是1:1解码。
    private static long asLong(Object applyResult) {
        if (applyResult instanceof byte[] bytes) {
            return Long.parseLong(new String(bytes, StandardCharsets.ISO_8859_1));
        }
        return 0;
    }

    /** 把leaderId解析成对方的RESP端点并回 {@code -MOVED}；未知leader回 {@code -CLUSTERDOWN}。 */
    private RespValue movedTo(NodeId leader) {
        if (leader != null) {
            Endpoint ep = respEndpoints.get(leader);
            if (ep != null) {
                return RespValue.error("MOVED 0 " + ep.host() + ":" + ep.port());
            }
        }
        return RespValue.error("CLUSTERDOWN leader unknown, retry");
    }

    private RespValue errorFor(Throwable err) {
        Throwable cause = (err instanceof CompletionException && err.getCause() != null) ? err.getCause() : err;
        if (cause instanceof NotLeaderException notLeader) {
            return movedTo(notLeader.leaderHint());
        }
        return RespValue.error("ERR " + cause.getMessage());
    }

    private void reply(ChannelHandlerContext ctx, RespValue value) {
        ctx.writeAndFlush(value);
    }

    /** 在future完成回调里写回：失败映射为 {@code -MOVED} / {@code -ERR}，否则写 {@code resp}。 */
    private void writeAsync(ChannelHandlerContext ctx, RespValue resp, Throwable err) {
        reply(ctx, err != null ? errorFor(err) : resp);
    }

    private static RespValue wrongArgs(String name) {
        return RespValue.error("ERR wrong number of arguments for '" + name.toLowerCase(Locale.ROOT) + "' command");
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("resp client exception (id={}): {}", clientId, cause.toString());
        ctx.writeAndFlush(RespValue.error("ERR " + cause.getMessage())).addListener(ChannelFutureListener.CLOSE);
    }
}
