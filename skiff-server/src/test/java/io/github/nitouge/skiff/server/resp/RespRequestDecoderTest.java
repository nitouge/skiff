package io.github.nitouge.skiff.server.resp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link RespRequestDecoder} 的解析与防护测试。重点回归审计修复：一条迟迟不带换行的行（内联命令 / {@code *N}、
 * {@code $len} 头行）必须在累积超过单行上限时断开，否则未认证远端可借此让累积缓冲无限增长 → OOM。
 */
class RespRequestDecoderTest {

    @Test
    void parsesBulkArrayCommand() {
        EmbeddedChannel ch = new EmbeddedChannel(new RespRequestDecoder());
        ch.writeInbound(Unpooled.copiedBuffer("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", StandardCharsets.UTF_8));
        RespCommand cmd = ch.readInbound();
        assertThat(cmd).isNotNull();
        assertThat(cmd.name()).isEqualTo("GET");
        assertThat(cmd.argc()).isEqualTo(1);
        assertThat(new String(cmd.arg(1), StandardCharsets.UTF_8)).isEqualTo("k");
        ch.finishAndReleaseAll();
    }

    @Test
    void parsesInlineCommand() {
        EmbeddedChannel ch = new EmbeddedChannel(new RespRequestDecoder());
        ch.writeInbound(Unpooled.copiedBuffer("PING\r\n", StandardCharsets.UTF_8));
        RespCommand cmd = ch.readInbound();
        assertThat(cmd).isNotNull();
        assertThat(cmd.name()).isEqualTo("PING");
        ch.finishAndReleaseAll();
    }

    @Test
    void halfPacketWithoutNewlineUnderCapWaitsForMore() {
        EmbeddedChannel ch = new EmbeddedChannel(new RespRequestDecoder());
        // 短的不完整行：尚无换行但未超上限 → 半包，等更多字节，不产出命令、不报错。
        ch.writeInbound(Unpooled.copiedBuffer("PIN", StandardCharsets.UTF_8));
        assertThat((Object) ch.readInbound()).as("半包不产出命令").isNull();
        ch.writeInbound(Unpooled.copiedBuffer("G\r\n", StandardCharsets.UTF_8));
        RespCommand cmd = ch.readInbound();
        assertThat(cmd).isNotNull();
        assertThat(cmd.name()).isEqualTo("PING");
        ch.finishAndReleaseAll();
    }

    @Test
    void overlongLineWithoutNewlineIsRejected() {
        EmbeddedChannel ch = new EmbeddedChannel(new RespRequestDecoder());
        byte[] flood = new byte[70 * 1024]; // > 64KiB单行上限，且无'\n'
        java.util.Arrays.fill(flood, (byte) 'A');
        ByteBuf buf = Unpooled.wrappedBuffer(flood);
        // 超过上限仍无换行 → DecoderException（连接将被关闭、缓冲释放），而非无限缓冲累积。
        assertThatThrownBy(() -> ch.writeInbound(buf)).isInstanceOf(DecoderException.class);
        // close()（而非finishAndReleaseAll）：通道已记录该异常，finishAndReleaseAll会重抛它；close仅释放资源。
        ch.close();
    }
}
