package io.github.nitouge.skiff.rpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.MsgType;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.SkiffEnvelope;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.RaftTransport;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * 出站Raft RPC的Netty客户端，实现 {@link RaftTransport}。每个peer维护一条惰性连接（断开后在下次发送时重连）；
 * 请求/响应以 {@code correlation_id} 关联到 {@link CompletableFuture}；超时使future以异常完成。
 * consensus核心对它一无所知——sim测试在Netty上仍能通过，即证明传输抽象站得住脚。
 *
 * <p>Windows使用NIO（不引入netty-epoll）。心跳总是有ack的request/response。
 */
public final class NettyRaftTransport implements RaftTransport {

    private static final Logger log = LoggerFactory.getLogger(NettyRaftTransport.class);

    @FunctionalInterface
    private interface ProtoParser<T> {
        T parse(ByteString payload) throws InvalidProtocolBufferException;
    }

    private static final class ChannelHolder {
        volatile Channel channel;
        CompletableFuture<Channel> connecting; // 进行中的连接（去重并发connect）
    }

    /** peer endpoint目录：NodeId → host:port，可在运行时经成员变更（updatePeers）扩充。 */
    private final Map<NodeId, Endpoint> peers = new ConcurrentHashMap<>();

    /** Netty I/O线程组：驱动所有出站连接的读写。 */
    private final EventLoopGroup group;

    /** 出站连接模板：统一pipeline（framing + envelope编解码 + 响应回调handler）。 */
    private final Bootstrap bootstrap;

    /** 每个peer一条惰性连接的holder：channel复用、并发connect去重。 */
    private final Map<NodeId, ChannelHolder> holders = new ConcurrentHashMap<>();

    /** 在途请求的回调表：correlation_id → 完成回调，收到响应/超时时触发。 */
    private final Map<Long, BiConsumer<SkiffEnvelope, Throwable>> pending = new ConcurrentHashMap<>();

    /** 单调递增的关联号生成器，为每个出站请求分配唯一correlation_id。 */
    private final AtomicLong correlation = new AtomicLong();

    public NettyRaftTransport(NodeId self, ClusterConfig cluster) {
        this.peers.putAll(cluster.peers());
        this.group = new NioEventLoopGroup(new DefaultThreadFactory("raft-out-" + self.value()));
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
                                p.addLast(new LengthFieldBasedFrameDecoder(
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

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(NodeId target, RequestVoteRequest request, Duration timeout) {
        return send(target, MsgType.REQUEST_VOTE_REQUEST, request, timeout, RequestVoteResponse::parseFrom);
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(NodeId target, AppendEntriesRequest request, Duration timeout) {
        return send(target, MsgType.APPEND_ENTRIES_REQUEST, request, timeout, AppendEntriesResponse::parseFrom);
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> installSnapshot(NodeId target, InstallSnapshotRequest request, Duration timeout) {
        return send(target, MsgType.INSTALL_SNAPSHOT_REQUEST, request, timeout, InstallSnapshotResponse::parseFrom);
    }

    @Override
    public void sendTimeoutNow(NodeId target, TimeoutNowRequest request) {
        // leadership transfer（fire-and-forget，无响应，不进pending关联表）。
        SkiffEnvelope envelope = SkiffEnvelope.newBuilder()
                .setMsgType(MsgType.TIMEOUT_NOW_REQUEST)
                .setCorrelationId(correlation.incrementAndGet())
                .setPayload(request.toByteString())
                .build();

        channel(target)
                .whenComplete(
                        (ch, connectErr) -> {
                            if (connectErr == null) {
                                ch.writeAndFlush(envelope); // 忽略写入结果
                            }
                        });
    }

    @Override
    public void updatePeers(Map<NodeId, Endpoint> updated) {
        // 合并新的peer endpoint（运行时成员变更新增的节点）。已有endpoint若变化则替换并丢弃旧连接，使下次发送重连。
        for (Map.Entry<NodeId, Endpoint> e : updated.entrySet()) {
            Endpoint old = peers.put(e.getKey(), e.getValue());
            if (old != null && !old.equals(e.getValue())) {
                log.info("transport peer {} endpoint changed {} -> {}, dropping stale connection", e.getKey(), old, e.getValue());
                ChannelHolder h = holders.remove(e.getKey());
                if (h != null) {
                    Channel ch;
                    synchronized (h) { // 与connect/closeFuture监听器同锁读取，维持holder的单锁约束
                        ch = h.channel;
                    }
                    if (ch != null) {
                        ch.close(); // 关闭连到旧地址的活跃连接；进行中的连接由connect监听器发现holder已摘除后自关（见channel()）
                    }
                }
            }
        }
    }

    @Override
    public void close() {
        int pendingCount = pending.size();
        pending.forEach((corr, p) -> p.accept(null, new IllegalStateException("transport closed")));
        pending.clear();
        for (ChannelHolder h : holders.values()) {
            Channel ch = h.channel;
            if (ch != null) {
                ch.close();
            }
        }
        group.shutdownGracefully();
        log.info("NettyRaftTransport closed (failed {} pending rpcs)", pendingCount);
    }

    private <T> CompletableFuture<T> send(NodeId target, MsgType type, Message request, Duration timeout, ProtoParser<T> parser) {
        long corr = correlation.incrementAndGet();
        CompletableFuture<T> future = new CompletableFuture<>();
        pending.put(
                corr,
                (env, err) -> {
                    if (err != null) {
                        future.completeExceptionally(err);
                        return;
                    }
                    try {
                        future.complete(parser.parse(env.getPayload()));
                    } catch (InvalidProtocolBufferException e) {
                        future.completeExceptionally(e);
                    }
                });

        SkiffEnvelope envelope = SkiffEnvelope.newBuilder()
                .setMsgType(type)
                .setCorrelationId(corr)
                .setPayload(request.toByteString())
                .build();
        if (log.isDebugEnabled()) {
            log.debug("rpc send -> {} type={} corrId={} bytes={}", target, type, corr, envelope.getPayload().size());
        }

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
            ScheduledFuture<?> timeoutTask = group.next()
                    .schedule(
                            () -> fail(corr, new TimeoutException("rpc timeout to " + target)),
                            timeout.toMillis(),
                            TimeUnit.MILLISECONDS);
            future.whenComplete((r, e) -> timeoutTask.cancel(false));
        } catch (RejectedExecutionException ex) {
            fail(corr, ex); // group正在关闭：移除pending并以异常完成future（而非向调用方抛出）
        }
        return future;
    }

    /** 按correlation_id把响应交付给等待的future；无匹配项（已超时/已失败移除）则静默丢弃。 */
    void deliver(long correlationId, SkiffEnvelope env) {
        BiConsumer<SkiffEnvelope, Throwable> p = pending.remove(correlationId);
        if (p != null) {
            p.accept(env, null);
        }
    }

    // 以异常完成等待中的future（超时、连接失败、写失败、传输关闭共用此路径）。
    // 基于pending.remove幂等：超时与正常响应竞争时，只有先remove成功的一方生效。
    private void fail(long correlationId, Throwable err) {
        BiConsumer<SkiffEnvelope, Throwable> p = pending.remove(correlationId);
        if (p != null) {
            p.accept(null, err);
        }
    }

    /** 返回一个已连接的channel；惰性连接、缓存，并在断开时重连（下次发送）。 */
    private CompletableFuture<Channel> channel(NodeId target) {
        Endpoint ep = peers.get(target);
        if (ep == null) {
            log.warn("transport send to unknown peer {} (known: {})", target, peers.keySet());
            return CompletableFuture.failedFuture(new IllegalArgumentException("unknown peer: " + target));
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
                                    boolean current;
                                    synchronized (holder) {
                                        // 仅当本holder仍是target的当前映射时才发布——否则它已被updatePeers因endpoint变更
                                        // 此连接连到的是<b>旧</b>地址，发布即泄漏一条TCP连接/fd；改为关闭并异常完成。
                                        current = holders.get(target) == holder;
                                        if (current) {
                                            // 原子地“发布channel + 清connecting”，避免出现两者皆null的窗口（重复连接）。
                                            holder.channel = ch;
                                            holder.connecting = null;
                                        }
                                    }
                                    if (!current) {
                                        ch.close();
                                        cf.completeExceptionally(new IllegalStateException("peer endpoint changed during connect: " + target));
                                        return;
                                    }
                                    ch.closeFuture()
                                            .addListener(
                                                    x -> {
                                                        synchronized (holder) {
                                                            if (holder.channel == ch) {
                                                                holder.channel = null; // 断开 → 下次重连
                                                            }
                                                        }
                                                        log.debug("transport connection to {} closed", target);
                                                    });
                                    log.debug("transport connected to {} ({}:{})", target, ep.host(), ep.port());
                                    cf.complete(ch);
                                } else {
                                    synchronized (holder) {
                                        holder.connecting = null;
                                    }
                                    log.debug("transport connect to {} ({}:{}) failed: {}", target, ep.host(), ep.port(), f.cause().toString());
                                    cf.completeExceptionally(f.cause());
                                }
                            });
            return cf;
        }
    }

    /** 入站处理器：把每个响应envelope按correlation_id交付。出错即关连接，由closeFuture监听器触发下次重连。 */
    private final class ClientHandler extends SimpleChannelInboundHandler<SkiffEnvelope> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, SkiffEnvelope env) {
            if (log.isDebugEnabled()) {
                log.debug("rpc receive response correlationId={}, msgType={}, payload bytes={}", env.getCorrelationId(), env.getMsgType(), env.getPayload().size());
            }
            deliver(env.getCorrelationId(), env);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.debug("rpc client exception on connection to {} — closing: {}", ctx.channel().remoteAddress(), cause.toString());
            ctx.close();
        }
    }
}
