package io.github.nitouge.skiff.client;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.proto.gen.KvResult;
import io.github.nitouge.skiff.proto.gen.MsgType;
import io.github.nitouge.skiff.proto.gen.SkiffEnvelope;
import io.github.nitouge.skiff.wire.EnvelopeDecoder;
import io.github.nitouge.skiff.wire.EnvelopeEncoder;
import io.github.nitouge.skiff.wire.RpcConstants;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.ScheduledFuture;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * 原生异步客户端，持有 {@code LeaderCache}，采用<b>redirect-not-proxy</b>：向某节点发命令，若得到
 * {@code RESULT_NOT_LEADER} 则按leaderHint更新缓存并以指数backoff重试；连接失败则轮询其它节点。每个
 * 客户端有稳定 {@code client_id} + 单调 {@code request_id}，配合状态机会话表实现at-most-once。
 *
 * <p>读一致性：leader本地读 + ReadIndex实现线性一致
 */
public final class SkiffClient implements AutoCloseable {

    private static final int MAX_ATTEMPTS = 16;
    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(2);
    private static final long BACKOFF_BASE_MS = 25;
    private static final long BACKOFF_CAP_MS = 500;

    /** 每个目标节点一份；channel复用、connecting去重并发连接（见 {@link io.netty.channel.Channel}）。 */
    private static final class ChannelHolder {
        volatile Channel channel;
        CompletableFuture<Channel> connecting; // 非null表示正有一次连接在途，后来者复用同一future
    }

    /** 节点遍历顺序：构造时固定，启动后用于连接失败时的轮询回退（redirect-not-proxy）。 */
    private final List<NodeId> nodeOrder;

    /** 全集群节点id → endpoint映射：命令发送、leaderHint重定向、连接失败轮询均据此查。 */
    private final Map<NodeId, Endpoint> endpoints;

    /** Netty I/O线程组：驱动所有出站连接的读写。 */
    private final EventLoopGroup group;

    /** 出站连接模板：统一pipeline（framing + envelope编解码 + 响应回调handler）。 */
    private final Bootstrap bootstrap;

    /** 每个目标节点一份：channel复用、并发connect去重。 */
    private final Map<NodeId, ChannelHolder> holders = new ConcurrentHashMap<>();

    /** 在途请求的回调表：correlation_id → 完成回调，收到响应/超时时触发。 */
    private final Map<Long, BiConsumer<KvResult, Throwable>> pending = new ConcurrentHashMap<>();

    /** 单调递增的关联号生成器：为每个出站请求分配唯一correlation_id。 */
    private final AtomicLong correlation = new AtomicLong();

    /** 客户端单调递增的request_id，配合clientId做at-most-once会话去重。 */
    private final AtomicLong requestId = new AtomicLong();

    /** 客户端稳定身份（每实例UUID），重启后改变以隔离旧会话——状态机以此为钥匙查会话表。 */
    private final String clientId = "client-" + UUID.randomUUID();

    /** 最近已知的leader节点id：避免每次都重定向，节省RTT；-MOVED响应会更新它。 */
    private volatile NodeId cachedLeader;

    public SkiffClient(ClusterConfig cluster) {
        this.endpoints = cluster.peers();
        this.nodeOrder = new ArrayList<>(endpoints.keySet());
        // 带clientId后缀的线程名：同JVM内多client实例时便于thread dump区分。
        this.group = new NioEventLoopGroup(new DefaultThreadFactory("skiff-client-" + clientId));
        this.bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 2000)
                .option(ChannelOption.TCP_NODELAY, true)
                .handler(
                        new ChannelInitializer<SocketChannel>() {
                            @Override
                            protected void initChannel(SocketChannel ch) {
                                ChannelPipeline p = ch.pipeline();
                                p.addLast(
                                        new LengthFieldBasedFrameDecoder(
                                                RpcConstants.MAX_FRAME_BYTES,
                                                0,
                                                4,
                                                0,
                                                4
                                        )
                                );
                                p.addLast(new LengthFieldPrepender(4));
                                p.addLast(new EnvelopeDecoder());
                                p.addLast(new EnvelopeEncoder());
                                p.addLast(new ClientHandler());
                            }
                        });
    }

    /**
     * 用集群peers字符串快速构造client（不走properties文件）。
     *
     * <p>适合嵌入式/测试场景：{@code SkiffClient.connect("n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003")}
     *
     * @param peersSpec 与 {@code cluster.peers} 同格式：{@code id=host:port,id=host:port,...}
     */
    public static SkiffClient connect(String peersSpec) {
        return new SkiffClient(ClusterConfig.parse(peersSpec));
    }

    /**
     * 从Skiff节点properties文件构造client——读 {@code cluster.peers} 直接连Raft端口。
     *
     * <p>这是最常用的入口：与 {@code SkiffServerMain} 用同一份 {@code config/n1.properties}，
     * 无需任何额外配置。{@code node.storageEngine} 等server-only字段被忽略。
     *
     * <p>注意：连的是 {@code cluster.peers} 里的Raft端口（默认7001/7002/7003），
     * <b>不是</b> RESP端口（{@code node.respPort}, 默认6380）。要走RESP请用redis-cli。
     *
     * @throws IllegalArgumentException properties缺失 {@code cluster.peers} 或格式非法
     */
    public static SkiffClient fromProperties(Path propertiesFile) {
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(propertiesFile)) {
            p.load(in);
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot read config: " + propertiesFile, e);
        }
        String peersSpec = p.getProperty("cluster.peers");
        if (StringUtils.isBlank(peersSpec)) {
            throw new IllegalArgumentException("missing required config 'cluster.peers' in " + propertiesFile);
        }
        return connect(peersSpec);
    }


    // ---- 公共API ------------------------------------------------------------

    /**
     * 设置key的值（SET语义）。若key已存在则覆盖。
     *
     * <p>写经Raft复制提交：多数派持久化 + apply到状态机后future才完成，
     * 保证已完成的写在集群多数派存活的前提下不丢失。
     *
     * @param key   键（任意二进制）
     * @param value 值（任意二进制）
     * @return 写入完成后完成的future（无返回值，成功即OK）
     */
    public CompletableFuture<Void> set(byte[] key, byte[] value) {
        return execute(command(KvOp.SET, key, value))
                .thenApply(r -> null);
    }

    /**
     * 获取key的值（GET语义，线性一致读）。
     *
     * <p>走ReadIndex协议：leader先确认自身仍合法（一轮心跳被多数派ack），
     * 再等 {@code lastApplied >= readIndex}，从状态机直接读——保证读到的值不早于
     * 请求发出时刻已提交的任何写。
     *
     * @param key 键（任意二进制）
     * @return 值存在时 {@code Optional.of(value)}，不存在时 {@code Optional.empty()}
     */
    public CompletableFuture<Optional<byte[]>> get(byte[] key) {
        return execute(command(KvOp.GET, key, null))
                .thenApply(r -> r.getFound() ? Optional.of(r.getValue().toByteArray()) : Optional.empty());
    }

    /**
     * 删除key（DEL语义）。key不存在时静默成功（幂等）。
     *
     * <p>与 {@link #set} 一样经Raft复制提交，多数派持久化后future完成。
     *
     * @param key 键（任意二进制）
     * @return 删除完成后完成的future（无返回值）
     */
    public CompletableFuture<Void> delete(byte[] key) {
        return execute(command(KvOp.DEL, key, null))
                .thenApply(r -> null);
    }

    /**
     * 仅当key不存在时设置其值（SETNX语义）。
     *
     * @return 是否真正写入了值——{@code true} 表示新写入，{@code false} 表示key已存在
     */
    public CompletableFuture<Boolean> setnx(byte[] key, byte[] value) {
        return execute(command(KvOp.SETNX, key, value))
                .thenApply(r -> decodeLong(r.getValue()) == 1L);
    }

    /**
     * 将key的整数值原子地加1。
     *
     * <p>原子性由Raft复制保证：所有读-改-写都在一次 {@code apply} 内完成，且由于
     * {@code clientId + requestId} 的at-most-once会话去重，重试不会双增。
     *
     * @return 自增后的新值
     * @throws IllegalStateException 若key当前值不是整数
     */
    public CompletableFuture<Long> incr(byte[] key) {
        return execute(command(KvOp.INCR, key, null))
                .thenApply(r -> decodeLong(r.getValue()));
    }

    /**
     * 公共入口下发的所有命令最终都走 {@code KvResult.value} 这段bytes：
     * SET回 {@code OK}，DEL/SETNX回 {@code 0}/{@code 1}，INCR回自增后的数字字符串。
     * 这里集中解析为long，方便上层直接用。
     */
    private static long decodeLong(com.google.protobuf.ByteString bs) {
        if (bs == null || bs.isEmpty()) {
            throw new IllegalStateException("empty value in KvResult (expected a numeric reply)");
        }
        try {
            return Long.parseLong(new String(bs.toByteArray(), StandardCharsets.UTF_8));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("KvResult value is not a number: " + bs.toStringUtf8());
        }
    }

    @Override
    public void close() {
        pending.forEach((corr, p) -> p.accept(null, new IllegalStateException("client closed")));
        pending.clear();
        for (ChannelHolder h : holders.values()) {
            Channel ch = h.channel;
            if (ch != null) {
                ch.close();
            }
        }
        group.shutdownGracefully();
    }


    // ---- 重定向 + backoff重试 -----------------------------------------------

    private CompletableFuture<KvResult> execute(KvCommand cmd) {
        CompletableFuture<KvResult> result = new CompletableFuture<>();
        attempt(cmd, 0, result);
        return result;
    }

    private void attempt(KvCommand cmd, int attemptNo, CompletableFuture<KvResult> result) {
        if (attemptNo >= MAX_ATTEMPTS) {
            result.completeExceptionally(new IllegalStateException("no leader after " + attemptNo + " attempts"));
            return;
        }
        NodeId target = pickTarget(attemptNo);
        sendTo(target, cmd)
                .whenComplete(
                        (res, err) -> {
                            if (err != null) {
                                cachedLeader = null; // 连接超时 → 清缓存，轮询其它节点
                                retry(cmd, attemptNo, result);
                                return;
                            }
                            switch (res.getStatus()) {
                                case RESULT_OK -> result.complete(res);
                                case RESULT_NOT_LEADER -> {
                                    String hint = res.getLeaderHint();
                                    NodeId hinted = hint.isEmpty() ? null : NodeId.of(hint);
                                    cachedLeader = (hinted != null && endpoints.containsKey(hinted)) ? hinted : null;
                                    retry(cmd, attemptNo, result);
                                }
                                default -> result.completeExceptionally(new RuntimeException("kv error: " + res.getError()));
                            }
                        });
    }

    private NodeId pickTarget(int attemptNo) {
        NodeId leader = cachedLeader;
        if (leader != null && endpoints.containsKey(leader)) {
            return leader;
        }
        // 无可信leader：按尝试次数轮询全部节点，迟早撞上当前leader
        return nodeOrder.get(attemptNo % nodeOrder.size());
    }

    private void retry(KvCommand cmd, int attemptNo, CompletableFuture<KvResult> result) {
        // 指数backoff，移位上限4防溢出，再用CAP封顶
        long backoff = Math.min(BACKOFF_CAP_MS, BACKOFF_BASE_MS << Math.min(attemptNo, 4));
        try {
            group.next().schedule(() -> attempt(cmd, attemptNo + 1, result), backoff, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ex) {
            result.completeExceptionally(ex);
        }
    }

    private KvCommand command(KvOp op, byte[] key, byte[] value) {
        KvCommand.Builder b = KvCommand.newBuilder()
                .setOp(op)
                .setKey(ByteString.copyFrom(key))
                .setClientId(clientId)
                .setRequestId(requestId.incrementAndGet());
        if (value != null) {
            b.setValue(ByteString.copyFrom(value));
        }
        return b.build();
    }


    // ---- 单次发送（一个节点）-------------------------------------------------

    private CompletableFuture<KvResult> sendTo(NodeId target, KvCommand cmd) {
        long corr = correlation.incrementAndGet();
        CompletableFuture<KvResult> future = new CompletableFuture<>();
        pending.put(corr, (res, err) -> {
            if (err != null) {
                future.completeExceptionally(err);
            } else {
                future.complete(res);
            }
        });

        SkiffEnvelope envelope = SkiffEnvelope.newBuilder()
                .setMsgType(MsgType.CLIENT_COMMAND_REQUEST)
                .setCorrelationId(corr)
                .setPayload(cmd.toByteString())
                .build();

        channel(target)
                .whenComplete(
                        (ch, connectErr) -> {
                            if (connectErr != null) {
                                fail(corr, connectErr);
                                return;
                            }
                            ch.writeAndFlush(envelope)
                                    .addListener(
                                            (ChannelFuture wf) -> {
                                                if (!wf.isSuccess()) {
                                                    fail(corr, wf.cause());
                                                }
                                            });
                        });

        try {
            ScheduledFuture<?> timeout = group.next()
                    .schedule(
                            () -> fail(corr, new TimeoutException("client rpc timeout to " + target)),
                            RPC_TIMEOUT.toMillis(),
                            TimeUnit.MILLISECONDS
                    );

            future.whenComplete((r, e) -> timeout.cancel(false)); // 提前完成则取消定时器，避免泄漏
        } catch (RejectedExecutionException ex) {
            fail(corr, ex);
        }
        return future;
    }

    // deliver与fail都先remove：响应与超时竞争时只有一方拿到回调，保证future只完成一次
    private void deliver(long corr, KvResult result) {
        BiConsumer<KvResult, Throwable> p = pending.remove(corr);
        if (p != null) {
            p.accept(result, null);
        }
    }

    private void fail(long corr, Throwable err) {
        BiConsumer<KvResult, Throwable> p = pending.remove(corr);
        if (p != null) {
            p.accept(null, err);
        }
    }

    private CompletableFuture<Channel> channel(NodeId target) {
        Endpoint ep = endpoints.get(target);
        if (ep == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("unknown node: " + target));
        }
        ChannelHolder holder = holders.computeIfAbsent(target, t -> new ChannelHolder());
        synchronized (holder) {
            if (holder.channel != null && holder.channel.isActive()) {
                return CompletableFuture.completedFuture(holder.channel);
            }
            if (holder.connecting != null) {
                return holder.connecting;
            }
            CompletableFuture<Channel> cf = new CompletableFuture<>();
            holder.connecting = cf;
            bootstrap.connect(ep.host(), ep.port())
                    .addListener(
                            (ChannelFuture f) -> {
                                if (f.isSuccess()) {
                                    Channel ch = f.channel();
                                    synchronized (holder) {
                                        holder.channel = ch;
                                        holder.connecting = null;
                                    }
                                    // 连接断开时清掉缓存；身份比较避免误清已被新连接替换的channel
                                    ch.closeFuture()
                                            .addListener(
                                                    x -> {
                                                        synchronized (holder) {
                                                            if (holder.channel == ch) {
                                                                holder.channel = null;
                                                            }
                                                        }
                                                    });
                                    cf.complete(ch);
                                } else {
                                    synchronized (holder) {
                                        holder.connecting = null;
                                    }
                                    cf.completeExceptionally(f.cause());
                                }
                            });
            return cf;
        }
    }

    private final class ClientHandler extends SimpleChannelInboundHandler<SkiffEnvelope> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, SkiffEnvelope env) throws Exception {
            if (env.getMsgType() == MsgType.CLIENT_COMMAND_RESPONSE) {
                deliver(env.getCorrelationId(), KvResult.parseFrom(env.getPayload()));
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }
    }
}
