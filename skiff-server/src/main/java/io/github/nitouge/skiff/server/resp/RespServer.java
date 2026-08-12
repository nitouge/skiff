package io.github.nitouge.skiff.server.resp;

import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.statemachine.KvStateMachine;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * RESP2前端Netty服务端：监听一个TCP端口（默认6380），把redis-cli/Jedis/Lettuce的命令接到
 * 本节点的 {@link RaftNode} + {@link KvStateMachine} 上（写经Raft提交，读为leader本地，非leader
 * {@code -MOVED} 重定向）。每个连接一个 {@link RespCommandHandler}（连接级会话id）。
 *
 * <p>解码/编码/派发都在event loop上：解析非阻塞，写/读经future异步完成后跨线程写回（Netty安全）。
 * {@code respEndpoints} 把集群里每个节点映射到其RESP端点，供 {@code -MOVED} 解析leader的host:port。
 */
public final class RespServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RespServer.class);

    /** RESP监听端口（默认6380）。 */
    private final int port;

    /** Raft共识节点：写命令经其propose提交，读命令经其linearRead保证线性一致。 */
    private final RaftNode node;

    /** KV状态机：leader本地读直接从此处查数据（已由Raft保证线性一致）。 */
    private final KvStateMachine stateMachine;

    /** 集群全部节点的RESP端点映射，供非leader节点构造 {@code -MOVED host:port} 重定向响应。 */
    private final Map<NodeId, Endpoint> respEndpoints;

    // 单调递增，给每个新连接派一个唯一的连接级序号
    private final AtomicLong connectionSeq = new AtomicLong();

    /**
     * 进程启动nonce：clientId语义是客户端实例身份而非TCP连接身份。RESP客户端
     * （redis-cli/Jedis/Lettuce）不向服务端提供稳定身份，故由服务端为每个连接编造clientId。
     * 但 {@code connectionSeq} 每次进程重启归零——若不加区分，重启后新连接又叫 {@code resp:n1:1}、
     * requestId从1起，会与<b>持久化并跨重启存活</b>的会话去重表旧条目 {@code (resp:n1:1, maxReqId>=1)}
     * 撞键，使新写被误判为重放而静默丢弃（写入OK但GET读回旧值）。每进程一个随机nonce → 重启即换新
     * clientId命名空间，绝不与旧持久化会话碰撞。nonce在leader侧生成、随propose写入log并复制给
     * follower，是合法的非确定性输入（apply阶段仍完全确定）。
     */
    private final String bootNonce = Long.toUnsignedString(java.util.UUID.randomUUID().getMostSignificantBits(), 36);

    /** Netty accept线程组（1线程）：负责接受客户端新连接。 */
    private EventLoopGroup bossGroup;

    /** Netty I/O线程组：负责已建连接的RESP解码/编码/派发（非阻塞）。 */
    private EventLoopGroup workerGroup;

    /** 服务端监听channel，close时用于优雅关闭端口。 */
    private Channel channel;

    public RespServer(int port, RaftNode node, KvStateMachine stateMachine, Map<NodeId, Endpoint> respEndpoints) {
        this.port = port;
        this.node = node;
        this.stateMachine = stateMachine;
        this.respEndpoints = respEndpoints;
    }

    public void start() {
        // 带端口的线程名：同一JVM内多RESP实例（测试）时thread dump可一眼分辨节点。
        bossGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("resp-boss-" + port));
        workerGroup = new NioEventLoopGroup(new DefaultThreadFactory("resp-worker-" + port));
        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_REUSEADDR, true)
                    .childHandler(
                            new ChannelInitializer<SocketChannel>() {
                                @Override
                                protected void initChannel(SocketChannel ch) {
                                    String clientId = "resp:" + node.id().value() + ":" + bootNonce + ":" + connectionSeq.incrementAndGet();
                                    ChannelPipeline p = ch.pipeline();
                                    p.addLast(new RespRequestDecoder());
                                    p.addLast(new RespResponseEncoder());
                                    p.addLast(new RespCommandHandler(node, stateMachine, respEndpoints, clientId));
                                }
                            }
                    );
            channel = bootstrap.bind(port).sync().channel();
            log.info("RespServer bound on port {} (node={})", port, node.id().value());
        } catch (Throwable t) {
            close(); // null-safe：bind失败/中断时关闭已创建的group，避免线程泄漏
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("failed binding RESP port " + port, t);
        }
    }

    /** 实际绑定的端口（传入0时由OS分配）。 */
    public int boundPort() {
        return ((InetSocketAddress) channel.localAddress()).getPort();
    }

    @Override
    public void close() {
        if (channel != null) {
            channel.close().awaitUninterruptibly();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        log.info("RespServer closed on port {} (node={})", port, node.id().value());
    }
}
