package io.github.nitouge.skiff.common;

import java.util.Objects;

/**
 * 节点用于监听对端RPC的网络地址（{@code host:port}）。
 *
 * <p>不可变值对象（record），可安全跨线程共享，并可直接用作集群成员表等的标识键。
 * 紧凑构造器在创建时即校验不变量：{@code host} 非空白、{@code port} 在[1, 65535]内，
 * 因此任何已构造的实例都是合法地址。
 */
public record Endpoint(String host, int port) {

    public Endpoint {
        Objects.requireNonNull(host, "host");
        if (host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
    }

    /** 解析 {@code host:port}（IPv4/主机名）。 */
    public static Endpoint parse(String hostPort) {
        Objects.requireNonNull(hostPort, "hostPort");
        // idx <= 0同时排除无冒号与冒号在首位（host为空）」；
        // idx == 末位则排除port为空。三者皆为非法输入。
        int idx = hostPort.lastIndexOf(':');
        if (idx <= 0 || idx == hostPort.length() - 1) {
            throw new IllegalArgumentException("expected host:port, got: " + hostPort);
        }
        String host = hostPort.substring(0, idx);
        int port;
        try {
            port = Integer.parseInt(hostPort.substring(idx + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid port in: " + hostPort, e);
        }
        return new Endpoint(host, port);
    }

    @Override
    public String toString() {
        return host + ":" + port;
    }
}
