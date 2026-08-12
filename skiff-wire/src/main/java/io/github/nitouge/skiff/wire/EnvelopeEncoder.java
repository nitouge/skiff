package io.github.nitouge.skiff.wire;

import io.github.nitouge.skiff.proto.gen.SkiffEnvelope;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.codec.MessageToByteEncoder;

/**
 * 出站：将 {@link SkiffEnvelope} 编码为原始字节流，随后由{@link LengthFieldPrepender} 添加4字节长度前缀。
 *
 * <p>Server（{@code skiff-rpc}）与 Client（{@code skiff-client}）共用该实现，保证两端Wire格式保持一致。
 */
public final class EnvelopeEncoder extends MessageToByteEncoder<SkiffEnvelope> {

    @Override
    protected void encode(ChannelHandlerContext ctx, SkiffEnvelope msg, ByteBuf out) {
        // 只写裸envelope字节；4字节长度前缀交给pipeline中位于本编码器之后的LengthFieldPrepender。
        out.writeBytes(msg.toByteArray());
    }
}
