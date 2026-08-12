package io.github.nitouge.skiff.wire;

import io.github.nitouge.skiff.proto.gen.SkiffEnvelope;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.MessageToMessageDecoder;

import java.util.List;

/**
 * 入站：将一个完整帧（由 {@link LengthFieldBasedFrameDecoder} 切分）解码为{@link SkiffEnvelope}。
 *
 * <p>该解码器仅负责反序列化Envelope（包含 {@code msg_type} 等元数据），不会解析其中的
 * {@code payload}，Payload的具体反序列化由上层Handler根据消息类型完成。
 *
 * <p>Server（{@code skiff-rpc}）与Client（{@code skiff-client}）共用该实现，以保证两端Wire格式保持一致。
 */
public final class EnvelopeDecoder extends MessageToMessageDecoder<ByteBuf> {

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        // 上游帧解码器已剥掉4字节长度前缀，故此处readableBytes()恰好是一个完整envelope帧。
        byte[] frame = new byte[in.readableBytes()];
        in.readBytes(frame);
        out.add(SkiffEnvelope.parseFrom(frame));
    }
}
