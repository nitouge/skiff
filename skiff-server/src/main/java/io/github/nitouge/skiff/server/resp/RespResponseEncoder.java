package io.github.nitouge.skiff.server.resp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.nio.charset.StandardCharsets;

/**
 * 把 {@link RespValue} 序列化为线上字节。每连接一个实例（持有该连接协商的协议版本）：默认<b>RESP2</b>；客户端发
 * {@code HELLO 3} 后切到<b>RESP3</b>（{@link #setResp3}）。两版差异：nil（RESP2 {@code $-1}/{@code *-1} vs RESP3
 * {@code _}）、map（RESP2退化为扁平数组 vs RESP3 {@code %}）。其余类型两版一致。
 */
public final class RespResponseEncoder extends MessageToByteEncoder<RespValue> {

    private static final byte[] CRLF = {'\r', '\n'};
    private static final byte[] NIL_BULK_2 = "$-1\r\n".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] NIL_ARRAY_2 = "*-1\r\n".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] NULL_3 = "_\r\n".getBytes(StandardCharsets.ISO_8859_1);

    private boolean resp3;

    /** 由 {@code HELLO 3} 触发：把本连接切到RESP3。 */
    public void setResp3(boolean resp3) {
        this.resp3 = resp3;
    }

    public boolean isResp3() {
        return resp3;
    }

    @Override
    protected void encode(ChannelHandlerContext ctx, RespValue msg, ByteBuf out) {
        write(out, msg, resp3);
    }

    static void write(ByteBuf out, RespValue v, boolean resp3) {
        if (v instanceof RespValue.Simple s) {
            out.writeByte('+');
            ascii(out, sanitizeLine(s.text()));
            out.writeBytes(CRLF);
        } else if (v instanceof RespValue.Error e) {
            out.writeByte('-');
            ascii(out, sanitizeLine(e.text()));
            out.writeBytes(CRLF);
        } else if (v instanceof RespValue.Int i) {
            out.writeByte(':');
            ascii(out, Long.toString(i.value()));
            out.writeBytes(CRLF);
        } else if (v instanceof RespValue.Bulk b) {
            if (b.data() == null) {
                out.writeBytes(resp3 ? NULL_3 : NIL_BULK_2);
            } else {
                out.writeByte('$');
                ascii(out, Integer.toString(b.data().length));
                out.writeBytes(CRLF);
                out.writeBytes(b.data());
                out.writeBytes(CRLF);
            }
        } else if (v instanceof RespValue.Arr a) {
            if (a.items() == null) {
                out.writeBytes(resp3 ? NULL_3 : NIL_ARRAY_2);
            } else {
                out.writeByte('*');
                ascii(out, Integer.toString(a.items().size()));
                out.writeBytes(CRLF);
                for (RespValue item : a.items()) {
                    write(out, item, resp3);
                }
            }
        } else if (v instanceof RespValue.Map m) {
            if (resp3) {
                out.writeByte('%');
                // entries为扁平的[k1,v1,…]，RESP3的%头计的是键值对数，故/2
                ascii(out, Integer.toString(m.entries().size() / 2));
            } else {
                out.writeByte('*'); // RESP2退化：扁平数组（k1,v1,k2,v2,…）
                ascii(out, Integer.toString(m.entries().size()));
            }
            out.writeBytes(CRLF);
            for (RespValue item : m.entries()) {
                write(out, item, resp3);
            }
        }
    }

    private static void ascii(ByteBuf out, String s) {
        out.writeBytes(s.getBytes(StandardCharsets.ISO_8859_1));
    }

    /**
     * 简单串(+)/错误(-) 行内绝不能出现CRLF（会把一条逻辑回复拆成多帧 → 响应流错位/response splitting）。
     * 这些文本通常由服务端构造，但未知命令的错误会回显 {@code cmd.name()}（源自客户端binary-safe bulk，可含\r\n），
     * 故在唯一的序列化出口统一把CR/LF替换为空格，保证该不变量与来源无关地成立。
     */
    private static String sanitizeLine(String s) {
        return (s.indexOf('\r') < 0 && s.indexOf('\n') < 0) ? s : s.replace('\r', ' ').replace('\n', ' ');
    }
}
