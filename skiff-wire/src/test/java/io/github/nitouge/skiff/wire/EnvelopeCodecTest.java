package io.github.nitouge.skiff.wire;

import io.github.nitouge.skiff.proto.gen.MsgType;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.SkiffEnvelope;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 长度前缀 + envelope编解码：解码往返一致、分片到达时正确重组（部分帧），编码产出可被解码的帧。
 *
 * <p>编码器（EnvelopeEncoder + LengthFieldPrepender）的端到端正确性由（{@code NettyClusterIntegrationTest}）
 * 在真实TCP上覆盖；此处只对解码/分帧路径做确定性单元测试（EmbeddedChannel的出站语义对单测编码器不友好）。
 *
 */
class EnvelopeCodecTest {

    private static SkiffEnvelope sample() {
        RequestVoteRequest req =
                RequestVoteRequest.newBuilder()
                        .setTerm(7)
                        .setCandidateId("n2")
                        .setLastLogIndex(3)
                        .setLastLogTerm(2)
                        .build();
        return SkiffEnvelope.newBuilder()
                .setMsgType(MsgType.REQUEST_VOTE_REQUEST)
                .setCorrelationId(42)
                .setPayload(req.toByteString())
                .build();
    }

    /** 手工构造线缆字节：4字节大端长度前缀 + envelope序列化。 */
    private static byte[] frame(SkiffEnvelope env) {
        byte[] body = env.toByteArray();
        ByteBuf buf = Unpooled.buffer(4 + body.length);
        buf.writeInt(body.length);
        buf.writeBytes(body);
        byte[] wire = new byte[buf.readableBytes()];
        buf.readBytes(wire);
        buf.release();
        return wire;
    }

    private static EmbeddedChannel decoder() {
        return new EmbeddedChannel(
                new LengthFieldBasedFrameDecoder(RpcConstants.MAX_FRAME_BYTES, 0, 4, 0, 4),
                new EnvelopeDecoder());
    }

    @Test
    void decodesAFramedEnvelope() {
        EmbeddedChannel rx = decoder();
        assertThat(rx.writeInbound(Unpooled.wrappedBuffer(frame(sample())))).isTrue();
        SkiffEnvelope decoded = rx.readInbound();
        assertThat(decoded.getMsgType()).isEqualTo(MsgType.REQUEST_VOTE_REQUEST);
        assertThat(decoded.getCorrelationId()).isEqualTo(42L);
        assertThat(decoded.getPayload()).isEqualTo(sample().getPayload());
        rx.finishAndReleaseAll();
    }

    @Test
    void reassemblesAcrossPartialFrames() {
        byte[] wire = frame(sample());
        EmbeddedChannel rx = decoder();
        // 逐字节喂入：解码器必须缓冲，直到完整帧到达才产出一个envelope。
        for (int i = 0; i < wire.length - 1; i++) {
            rx.writeInbound(Unpooled.wrappedBuffer(new byte[]{wire[i]}));
            assertThat((Object) rx.readInbound()).as("帧未完整时不应产出").isNull();
        }
        rx.writeInbound(Unpooled.wrappedBuffer(new byte[]{wire[wire.length - 1]}));
        SkiffEnvelope decoded = rx.readInbound();
        assertThat(decoded).isNotNull();
        assertThat(decoded.getCorrelationId()).isEqualTo(42L);
        assertThat(decoded.getPayload()).isEqualTo(sample().getPayload());
        rx.finishAndReleaseAll();
    }

}
