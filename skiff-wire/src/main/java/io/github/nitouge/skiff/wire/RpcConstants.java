package io.github.nitouge.skiff.wire;

/**
 * 传输层（Netty）的帧编解码常量。
 *
 * <p>线缆帧格式为4字节长度前缀（大端）+ 负载，长度前缀由{@link io.netty.handler.codec.LengthFieldBasedFrameDecoder} 解析，
 * 故此处的上限同时也是单帧负载大小的硬性约束。server与client共用同一上限，保证两端对帧大小的判定一致。
 */
public final class RpcConstants {

    private RpcConstants() {
    }

    /** 帧长上限（64MiB），用于 {@link io.netty.handler.codec.LengthFieldBasedFrameDecoder} 的保护。 */
    public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;

}
