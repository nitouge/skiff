/**
 * Netty传输层：{@link io.github.nitouge.skiff.rpc.NettyRaftTransport} 实现{@link io.github.nitouge.skiff.raft.RaftTransport}；
 * {@link io.github.nitouge.skiff.rpc.NettyRaftServer} 将入站的 {@link io.github.nitouge.skiff.proto.gen.SkiffEnvelope}
 * 分发给 {@link io.github.nitouge.skiff.raft.RaftRpcService}。
 * 采用长度前缀的protobuf编解码、连接按peer复用 (connection-per-peer)、关联ID (correlation ID)、重连/退避、背压 (backpressure)。
 */
package io.github.nitouge.skiff.rpc;
