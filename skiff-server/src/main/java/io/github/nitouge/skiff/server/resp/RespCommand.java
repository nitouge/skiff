package io.github.nitouge.skiff.server.resp;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;

/**
 * 一条已解码的客户端请求：命令名 + 参数（均为二进制安全的字节）。{@code args.get(0)} 是命令名，其余为参数
 * （例如 {@code SET foo bar} → {@code ["SET","foo","bar"]}）。由 {@link RespRequestDecoder} 产出。
 */
public record RespCommand(List<byte[]> args) {

    /** 命令名（大写、ASCII）；用于在 {@link RespCommandHandler} 里查表派发。 */
    public String name() {
        // 必须用Locale.ROOT：默认locale（如土耳其语）下 'i'.toUpperCase()会变成 'İ'，
        // 使INCR/INFO等i开头命令无法匹配switch（Redis命令大小写不敏感，客户端常发小写）。
        return new String(args.get(0), StandardCharsets.ISO_8859_1).toUpperCase(Locale.ROOT);
    }

    /** 参数个数（不含命令名）。 */
    public int argc() {
        return args.size() - 1;
    }

    /** 第i个参数（从1开始；i=0即命令名）。 */
    public byte[] arg(int i) {
        return args.get(i);
    }
}
