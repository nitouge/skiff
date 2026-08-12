package io.github.nitouge.skiff.server.resp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.DecoderException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * 把入站字节解析为 {@link RespCommand}。支持两种RESP2请求形态：
 *
 * <ul>
 *   <li><b>批量串数组</b>（redis-cli/Jedis/Lettuce用）：{@code *N\r\n$len\r\n<bytes>\r\n ...}；
 *   <li><b>内联命令</b>（telnet/裸TCP调试用）：一行以空格分隔的token，如 {@code PING\r\n}。
 * </ul>
 *
 * <p>每次 {@code decode} 至多产出一条完整命令；半包时回退readerIndex等待更多字节（不消费）。单条命令的
 * 各readLine/readBytes在半包时一律不前进readerIndex越过未就绪边界，故重试是幂等的。
 */
public final class RespRequestDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(RespRequestDecoder.class);

    /** 单个批量串的上限（与Raft帧上限一致，64MiB），防止恶意/损坏的长度头吃光内存。 */
    private static final int MAX_BULK_BYTES = 64 * 1024 * 1024;

    /** 一次请求里参数个数上限（防御性）。 */
    private static final int MAX_ARGS = 1024 * 1024;

    /**
     * 单行（内联命令行 / {@code *N}、{@code $len} 头行）字节上限（与Redis {@code PROTO_INLINE_MAX_SIZE} 一致，64KiB）。
     * 无此上限时，一个不带换行的连接会让 {@link ByteToMessageDecoder} 的累积缓冲无限增长（readLine找不到 {@code \n}
     * 便一直return null等更多字节）→ 未认证远端可借此OOM本节点。bulk数据另由 {@link #MAX_BULK_BYTES} 约束。
     */
    private static final int MAX_LINE_BYTES = 64 * 1024;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (!in.isReadable()) {
            return;
        }
        in.markReaderIndex();
        byte first = in.getByte(in.readerIndex());
        List<byte[]> args = (first == '*') ? parseArray(in) : parseInline(in);
        if (args == null) { // 半包：回退，等更多字节
            in.resetReaderIndex();
            return;
        }
        if (!args.isEmpty()) { // 跳过空内联行
            out.add(new RespCommand(args));
        }
    }

    /** 解析 {@code *N\r\n($len\r\n<bytes>\r\n) x N}；半包返回null。 */
    private static List<byte[]> parseArray(ByteBuf in) {
        byte[] header = readLine(in);
        if (header == null) {
            return null;
        }
        int count = parseLen(header, 1, "array length");
        if (count <= 0) {
            return List.of();
        }
        if (count > MAX_ARGS) {
            throw new DecoderException("too many arguments: " + count);
        }
        List<byte[]> args = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] lenLine = readLine(in);
            if (lenLine == null) {
                return null;
            }
            if (lenLine.length == 0 || lenLine[0] != '$') {
                throw new DecoderException("expected '$' bulk header");
            }
            int len = parseLen(lenLine, 1, "bulk length");
            if (len < 0 || len > MAX_BULK_BYTES) {
                throw new DecoderException("invalid bulk length: " + len);
            }
            if (in.readableBytes() < len + 2) { // 数据 + CRLF尚未到齐
                return null;
            }
            byte[] data = new byte[len];
            in.readBytes(data);
            in.skipBytes(2); // CRLF
            args.add(data);
        }
        return args;
    }

    /** 解析一行内联命令（空格分隔）；半包返回null，空行返回空列表（被上层忽略）。 */
    private static List<byte[]> parseInline(ByteBuf in) {
        byte[] line = readLine(in);
        if (line == null) {
            return null;
        }
        List<byte[]> args = new ArrayList<>();
        int i = 0;
        while (i < line.length) {
            while (i < line.length && line[i] == ' ') {
                i++;
            }
            int start = i;
            while (i < line.length && line[i] != ' ') {
                i++;
            }
            if (i > start) {
                byte[] tok = new byte[i - start];
                System.arraycopy(line, start, tok, 0, i - start);
                args.add(tok);
            }
        }
        return args;
    }

    /**
     * 读取直到（含）下一个 {@code \n} 的一行，返回不含尾部CRLF的字节；找不到 {@code \n} 时返回null且
     * <b>不</b>前进readerIndex（半包安全）。
     */
    private static byte[] readLine(ByteBuf in) {
        int start = in.readerIndex();
        int nl = in.indexOf(start, in.writerIndex(), (byte) '\n');
        if (nl < 0) {
            // 尚无换行：真正的半包就继续等；但若已积累超过单行上限仍无'\n'，判定为恶意/损坏输入并断开，
            // 否则累积缓冲会无限增长（未认证远端OOM）。抛出会经RespCommandHandler.exceptionCaught关连接、释放缓冲。
            if (in.writerIndex() - start > MAX_LINE_BYTES) {
                log.warn("RESP decode: line exceeds {} bytes without CRLF — closing connection (possible abuse)",
                        MAX_LINE_BYTES);
                throw new DecoderException("RESP line exceeds " + MAX_LINE_BYTES + " bytes without CRLF");
            }
            return null;
        }
        int end = nl;
        if (end > start && in.getByte(end - 1) == '\r') {
            end--;
        }
        byte[] line = new byte[end - start];
        in.getBytes(start, line);
        in.readerIndex(nl + 1);
        return line;
    }

    private static int parseLen(byte[] line, int offset, String what) {
        try {
            // 长度头是ASCII数字；ISO-8859-1做无损字节→字符映射（不会抛错），trim容忍尾随空白。
            return Integer.parseInt(new String(line, offset, line.length - offset, StandardCharsets.ISO_8859_1).trim());
        } catch (NumberFormatException e) {
            log.warn("RESP decode: invalid {} (line={})", what, new String(line, StandardCharsets.ISO_8859_1));
            throw new DecoderException("invalid " + what, e);
        }
    }
}
