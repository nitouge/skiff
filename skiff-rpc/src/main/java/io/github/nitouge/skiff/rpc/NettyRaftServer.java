package io.github.nitouge.skiff.rpc;

import com.google.protobuf.Message;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.MsgType;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.SkiffEnvelope;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.ClientRpcService;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftRpcService;
import io.github.nitouge.skiff.wire.EnvelopeDecoder;
import io.github.nitouge.skiff.wire.EnvelopeEncoder;
import io.github.nitouge.skiff.wire.RpcConstants;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutorGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;

/**
 * 入站Raft RPC的Netty服务端。监听一个TCP端口，按 {@code msg_type} 把 {@link SkiffEnvelope}
 * 路由到注入的 {@link RaftRpcService}（即 {@link RaftNode}），并以相同的 {@code correlation_id} 回送响应。
 *
 * <p>event loop只做framing + envelope解析（永不阻塞）；payload解析与分发在独立的RPC executor上进行。
 * Windows使用NIO selector（不引入netty-epoll）。绑定由skiff-server负责把具体 {@link RaftRpcService}
 * 注入进来——从而 {@code rpc → raft} 保持无环。
 */
public final class NettyRaftServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(NettyRaftServer.class);

    /** 监听端口（peer的入站RPC连到此处）。 */
    private final int port;

    /** Raft RPC处理器（即 {@link RaftNode}）：投票/AppendEntries/InstallSnapshot等入站请求分派给它。 */
    private final RaftRpcService service;

    /** 客户端命令处理器（可空）：仅Raft的服务器无此项，装配了才处理客户端KvCommand。 */
    private final ClientRpcService clientService;

    /** Netty accept线程组（1线程即可）：负责接受新连接。 */
    private EventLoopGroup bossGroup;

    /** Netty I/O线程组：负责已建连接的读写（framing + envelope解析，永不阻塞）。 */
    private EventLoopGroup workerGroup;

    /** 独立RPC executor：payload解析与业务分发在此进行，避免阻塞I/O线程。 */
    private EventExecutorGroup rpcExecutor;

    /** 服务端监听channel，close时用于优雅关闭。 */
    private Channel channel;

    public NettyRaftServer(int port, RaftRpcService service) {
        this(port, service, null);
    }

    public NettyRaftServer(int port, RaftRpcService service, ClientRpcService clientService) {
        this.port = port;
        this.service = service;
        this.clientService = clientService;
    }

    public void start() {
        // 带端口的线程名：同一JVM内多节点（sim/嵌入式）时便于按节点排查线程栈。
        bossGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("raft-rpc-boss-" + port));
        workerGroup = new NioEventLoopGroup(new DefaultThreadFactory("raft-rpc-worker-" + port));
        rpcExecutor = new DefaultEventExecutorGroup(
                Math.max(2, Runtime.getRuntime().availableProcessors()),
                new DefaultThreadFactory("raft-rpc-exec-" + port)
        );

        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_REUSEADDR, true) // 便于端口快速重绑（重连测试）
                    .childHandler(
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
                                    p.addLast(rpcExecutor, new ServerHandler(service, clientService)); // 解析+分发在event loop之外
                                }
                            });
            channel = bootstrap.bind(port).sync().channel();
            log.info("NettyRaftServer bound on port {} (local={})", port, channel.localAddress());
        } catch (Throwable t) {
            close(); // null-safe：bind失败/中断时关闭已创建的group/executor，避免线程泄漏
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("NettyRaftServer failed binding port " + port, t);
        }
    }

    /** 实际绑定的端口（传入0时由OS分配） */
    public int boundPort() {
        return ((InetSocketAddress) channel.localAddress()).getPort();
    }

    @Override
    public void close() {
        if (channel != null) {
            channel.close().awaitUninterruptibly();
        }
        if (rpcExecutor != null) {
            rpcExecutor.shutdownGracefully();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        log.info("NettyRaftServer closed on port {}", port);
    }

    /**
     * 按 {@code msg_type} 解析payload并分发到 {@link RaftRpcService} / {@link ClientRpcService}，
     * 用相同的 {@code correlation_id} 回送响应。运行在 {@code rpcExecutor} 上（见 {@code initChannel} 中
     * 带executor的 {@code addLast}），故protobuf解析与下游分发都不占用event loop。
     */
    private static final class ServerHandler extends SimpleChannelInboundHandler<SkiffEnvelope> {

        private final RaftRpcService service;
        private final ClientRpcService clientService;

        ServerHandler(RaftRpcService service, ClientRpcService clientService) {
            this.service = service;
            this.clientService = clientService;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, SkiffEnvelope envelope) throws Exception {
            long correlationId = envelope.getCorrelationId();
            if (log.isDebugEnabled()) {
                log.debug("rpc recv msgType={} corrId={} bytes={} from={}",
                        envelope.getMsgType(), correlationId, envelope.getPayload().size(), ctx.channel().remoteAddress());
            }
            switch (envelope.getMsgType()) {
                case REQUEST_VOTE_REQUEST -> {
                    RequestVoteRequest req = RequestVoteRequest.parseFrom(envelope.getPayload());
                    service.handleRequestVote(req)
                            .whenComplete(
                                    (resp, err) -> reply(ctx, MsgType.REQUEST_VOTE_RESPONSE, correlationId, resp)
                            );
                }
                case APPEND_ENTRIES_REQUEST -> {
                    AppendEntriesRequest req = AppendEntriesRequest.parseFrom(envelope.getPayload());
                    service.handleAppendEntries(req)
                            .whenComplete(
                                    (resp, err) -> reply(ctx, MsgType.APPEND_ENTRIES_RESPONSE, correlationId, resp)
                            );
                }
                case INSTALL_SNAPSHOT_REQUEST -> {
                    InstallSnapshotRequest req = InstallSnapshotRequest.parseFrom(envelope.getPayload());
                    service.handleInstallSnapshot(req)
                            .whenComplete(
                                    (resp, err) -> reply(ctx, MsgType.INSTALL_SNAPSHOT_RESPONSE, correlationId, resp)
                            );
                }
                case CLIENT_COMMAND_REQUEST -> {
                    if (clientService != null) {
                        KvCommand cmd = KvCommand.parseFrom(envelope.getPayload());
                        clientService.handleClientCommand(cmd)
                                .whenComplete(
                                        (resp, err) -> reply(ctx, MsgType.CLIENT_COMMAND_RESPONSE, correlationId, resp)
                                );
                    }
                }
                case TIMEOUT_NOW_REQUEST -> {
                    // leadership transfer（fire-and-forget，无响应）。
                    service.handleTimeoutNow(TimeoutNowRequest.parseFrom(envelope.getPayload()));
                }
                default -> {
                    // 未知msg_type：忽略（发起方将超时）。
                    log.warn("rpc received unknown msgType={} corrId={} — ignored", envelope.getMsgType(), correlationId);
                }
            }
        }

        private static void reply(ChannelHandlerContext ctx, MsgType type, long correlationId, Message resp) {
            if (resp == null) {
                log.debug("rpc handler returned null for type={} corrId={} — no reply (peer will timeout)", type, correlationId);
                return; // handler以异常完成（如未实现）——不回响应，让发起方超时
            }
            SkiffEnvelope envelope = SkiffEnvelope.newBuilder()
                    .setMsgType(type)
                    .setCorrelationId(correlationId)
                    .setPayload(resp.toByteString())
                    .build();
            ctx.writeAndFlush(envelope);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            // 解码失败或下游异常：丢弃这条连接，发起方将超时并重连
            log.warn("rpc server exception on connection from {} — closing: {}", ctx.channel().remoteAddress(), cause.toString());
            ctx.close();
        }
    }
}
