package io.github.nitouge.skiff.server.resp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * RESP3编码差异——map（{@code %} vs RESP2扁平数组）、nil（{@code _} vs {@code $-1}/{@code *-1}）。
 */
class RespEncoderResp3Test {

    private static String enc(RespValue v, boolean resp3) {
        ByteBuf buf = Unpooled.buffer();
        try {
            RespResponseEncoder.write(buf, v, resp3);
            byte[] b = new byte[buf.readableBytes()];
            buf.readBytes(b);
            return new String(b, StandardCharsets.ISO_8859_1);
        } finally {
            buf.release();
        }
    }

    @Test
    void nilBulkDiffersByProtocol() {
        assertThat(enc(RespValue.nil(), false)).isEqualTo("$-1\r\n");
        assertThat(enc(RespValue.nil(), true)).isEqualTo("_\r\n");
    }

    @Test
    void nilArrayDiffersByProtocol() {
        RespValue nilArr = RespValue.array(null);
        assertThat(enc(nilArr, false)).isEqualTo("*-1\r\n");
        assertThat(enc(nilArr, true)).isEqualTo("_\r\n");
    }

    @Test
    void mapEncodesAsResp3MapOrResp2FlatArray() {
        RespValue m = RespValue.map(
                List.of(
                        RespValue.bulk("proto".getBytes(StandardCharsets.UTF_8)),
                        RespValue.integer(3)
                )
        );
        assertThat(enc(m, true)).as("RESP3 map %1").isEqualTo("%1\r\n$5\r\nproto\r\n:3\r\n");
        assertThat(enc(m, false)).as("RESP2 退化为扁平数组 *2").isEqualTo("*2\r\n$5\r\nproto\r\n:3\r\n");
    }

    @Test
    void errorAndSimpleWithEmbeddedCrlfAreSanitized() {
        // 客户端可经未知命令名等把\r\n注入错误回显；编码器必须把行内CRLF替换为空格，
        // 否则一条逻辑回复会被拆成多帧（RESP response splitting/响应流错位）。
        assertThat(enc(RespValue.error("ERR bad\r\nINJECTED"), false))
                .as("错误串行内CRLF被净化为空格")
                .isEqualTo("-ERR bad  INJECTED\r\n");

        assertThat(enc(RespValue.simple("a\rb\nc"), true))
                .as("简单串行内CR/LF被净化为空格")
                .isEqualTo("+a b c\r\n");
    }

    @Test
    void scalarsAreIdenticalAcrossProtocols() {
        assertThat(enc(RespValue.ok(), false)).isEqualTo(enc(RespValue.ok(), true)).isEqualTo("+OK\r\n");
        assertThat(enc(RespValue.integer(7), false)).isEqualTo(enc(RespValue.integer(7), true)).isEqualTo(":7\r\n");
        assertThat(enc(RespValue.bulk("hi".getBytes(StandardCharsets.UTF_8)), true)).isEqualTo("$2\r\nhi\r\n");
    }
}
