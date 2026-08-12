/**
 * 原生异步client：{@link io.github.nitouge.skiff.client.SkiffClient} 带有leader缓存、
 * 重定向而非代理（redirect-not-proxy）的重试、指数退避以及兼容RESP的接口。
 *
 * <h2>用法</h2>
 *
 * <p>Skiff节点暴露两个独立的前端：
 * <ul>
 *   <li><b>RESP前端</b>（默认端口6380）- 用redis-cli等RESP客户端连接。
 *   <li><b>原生envelope前端</b>（默认端口7001/7002/7003，由 {@code cluster.peers} 指定）——
 *       本 {@link io.github.nitouge.skiff.client.SkiffClient} 走这条线，{@code set/get/delete} 直接调Raft，无RESP编解码开销。</li>
 * </ul>
 *
 * <h2>三种构造方式</h2>
 *
 * <p><b>1.从Skiff properties文件构造（最常用，与SkiffServerMain共用配置）：</b>
 *
 * <pre>{@code
 * try (SkiffClient client = SkiffClient.fromProperties(Path.of("config/n1.properties"))) {
 *     client.set("foo".getBytes(), "bar".getBytes()).get(5, TimeUnit.SECONDS);
 *     Optional<byte[]> v = client.get("foo".getBytes()).get(5, TimeUnit.SECONDS);
 * }
 * }</pre>
 *
 * <p><b>2.从peers字符串直接构造（嵌入式/测试场景）：</b>
 *
 * <pre>{@code
 * try (SkiffClient client = SkiffClient.connect(
 *         "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003")) {
 *     ...
 * }
 * }</pre>
 *
 * <p><b>3.显式传 {@link io.github.nitouge.skiff.common.ClusterConfig}（程序化构造，最灵活）：</b>
 *
 * <pre>{@code
 * ClusterConfig cluster = new ClusterConfig(Map.of(
 *     NodeId.of("n1"), Endpoint.parse("127.0.0.1:7001")));
 * try (SkiffClient client = new SkiffClient(cluster)) {
 *     ...
 * }
 * }</pre>
 */
package io.github.nitouge.skiff.client;