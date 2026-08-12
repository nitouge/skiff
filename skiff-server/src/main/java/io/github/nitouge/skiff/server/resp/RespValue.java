package io.github.nitouge.skiff.server.resp;

import java.util.List;

/**
 * RESP协议中的一个响应值封装为不可变记录（参见
 * <a href="https://redis.io/docs/reference/protocol-spec/">RESP Protocol Specification</a>）。
 * {@link RespResponseEncoder} 按连接协商的协议版本序列化：RESP2（默认）或RESP3（经 {@code HELLO 3} 切换）。
 *
 * <p> {@link Bulk} 的 {@code data == null} 表示nil（RESP2 {@code $-1}、RESP3 {@code _}）；{@link Arr} 的
 * {@code items == null} 表示nil数组。{@link Map}（RESP3 的 {@code %}，RESP2 退化为扁平数组）用于 {@code HELLO}
 * 的服务端属性回复。
 *
 * <p> 简单串和错误串不得包含CRLF。虽然大多数响应由服务端构造，但错误消息可能回显客户端输入（例如未知命令名）。
 * 因此，由 {@link RespResponseEncoder} 在序列化阶段统一将CR/LF替换为空格，作为防御性措施，避免Response Splitting。
 */
public sealed interface RespValue permits RespValue.Simple, RespValue.Error, RespValue.Int, RespValue.Bulk, RespValue.Arr, RespValue.Map {

    /** {@code +OK\r\n} 之类的简单串。 */
    record Simple(String text) implements RespValue {
    }

    /** {@code -ERR ...\r\n} 之类的错误串（首词通常是大写错误码，如 {@code ERR} / {@code MOVED}）。 */
    record Error(String text) implements RespValue {
    }

    /** {@code :123\r\n} 整数。 */
    record Int(long value) implements RespValue {
    }

    /** 二进制安全的批量串；{@code data == null} → 空（nil）。 */
    record Bulk(byte[] data) implements RespValue {
    }

    /** 数组；{@code items == null} → 空（nil）数组。 */
    record Arr(List<RespValue> items) implements RespValue {
    }

    /** 映射（RESP3 {@code %}）；{@code entries} 为扁平的[k1,v1,k2,v2,…]（偶数长）。RESP2下退化为扁平数组。 */
    record Map(List<RespValue> entries) implements RespValue {
    }

    static RespValue ok() {
        return new Simple("OK");
    }

    static RespValue pong() {
        return new Simple("PONG");
    }

    static RespValue simple(String text) {
        return new Simple(text);
    }

    static RespValue error(String text) {
        return new Error(text);
    }

    static RespValue integer(long value) {
        return new Int(value);
    }

    static RespValue bulk(byte[] data) {
        return new Bulk(data);
    }

    static RespValue nil() {
        return new Bulk(null);
    }

    static RespValue array(List<RespValue> items) {
        return new Arr(items);
    }

    static RespValue map(List<RespValue> entries) {
        return new Map(entries);
    }
}
