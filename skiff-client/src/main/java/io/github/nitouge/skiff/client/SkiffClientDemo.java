package io.github.nitouge.skiff.client;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * 项目里嵌入 {@link SkiffClient} 的可运行编程示例。
 *
 * <p>演示四个真实场景：
 * <ol>
 *   <li><b>同步阻塞</b>：{@code .get(timeout)} 简单直接，适合命令行工具/测试代码</li>
 *   <li><b>异步链式</b>：{@code thenCompose/thenApply/thenAccept} 组合future，非阻塞</li>
 *   <li><b>并发批量</b>：{@code CompletableFuture.allOf} 并发写多个key</li>
 *   <li><b>错误处理</b>：{@code exceptionally/handle} 区分业务错误与连接错误</li>
 * </ol>
 *
 * <p>最后展示一个"业务封装层"模式——把SkiffClient包装成 {@link UserCache}，
 * 模拟真实项目里如何把它藏在DAO/Repository后面，对上层只暴露业务方法。
 *
 * <h2>运行</h2>
 *
 * <pre>
 * # 先启动集群，例如单节点:
 * #   ./gradlew :skiff-server:run --args="config/single.properties"
 *
 * # 再跑这个demo:
 * ./gradlew :skiff-client:runDemo
 * # 或直接通过mainClass:
 * ./gradlew :skiff-client:run --args="config/single.properties"
 * </pre>
 */
public final class SkiffClientDemo {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static final String PEERS = "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003";

    private SkiffClientDemo() {
    }

    public static void main(String[] args) throws Exception {
        String arg = args.length >= 1 ? args[0] : "config/n1.properties";
        Path configPath = Path.of(arg);
        SkiffClient client = configPath.toFile().exists()
                ? SkiffClient.fromProperties(configPath)
                : SkiffClient.connect(PEERS);

        System.out.println("=== 1.同步阻塞（最简单）===");
        syncDemo(client);

        System.out.println("=== 2.异步链式（不阻塞调用线程）===");
        asyncChainDemo(client);

        System.out.println("=== 3.并发批量（CompletableFuture.allOf）===");
        concurrentBatchDemo(client);

        System.out.println("=== 4.错误处理（区分业务错误与连接错误）===");
        errorHandlingDemo(client);

        System.out.println("=== 5.业务封装层（DAO/Repository 模式）===");
        businessLayerDemo(client);

        client.close();
    }


    // ---- 1.同步阻塞 ------------------------------------------------------------

    private static void syncDemo(SkiffClient client) throws Exception {
        // 适合：脚本、CLI、测试代码；简单直接，错误直接抛。
        client.set(bytes("user:1"), bytes("evalu")).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        Optional<byte[]> got = client.get(bytes("user:1")).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        System.out.println("sync get = " + got.map(SkiffClientDemo::str).orElse("(nil)"));
        client.delete(bytes("user:1")).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }


    // ---- 2.异步链式 ------------------------------------------------------------

    private static void asyncChainDemo(SkiffClient client) {
        // 适合：Web服务器、消息消费者；不阻塞工作线程，通过future链组合。
        CompletableFuture<Void> pipeline = client.set(bytes("session:42"), bytes("active"))
                .thenCompose(ignored -> client.get(bytes("session:42")))
                .thenApply(opt -> opt.map(SkiffClientDemo::str).orElse("(nil)"))
                .thenAccept(value -> System.out.println("async chain: session:42 = " + value))
                .thenCompose(ignored -> client.delete(bytes("session:42")))
                .whenComplete((v, err) -> {
                    if (err != null) {
                        System.err.println("async pipeline failed: ");
                        err.printStackTrace(System.err);
                    } else {
                        System.out.println("async pipeline done");
                    }
                });
        pipeline.join();
    }


    // ---- 3.并发批量 ------------------------------------------------------------

    private static void concurrentBatchDemo(SkiffClient client) throws Exception {
        // 适合：批量写入、迁移场景；多个请求并发发出，不等前一个完成再发下一个。
        List<CompletableFuture<Void>> writes = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            writes.add(client.set(bytes("batch:" + i), bytes("v" + i)));
        }
        // allOf等所有写完成（注意：全部完成时各future已被各自.get之外的代码消费，
        // 它的"等所有"语义只关心是否都正常返回；这里没单独消费返回，所以allOf就够了）
        CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        // 读回验证：并发读也能体现leader cache的好处（不会每次都轮询）。
        List<CompletableFuture<Optional<byte[]>>> reads = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            reads.add(client.get(bytes("batch:" + i)));
        }
        CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        System.out.println("concurrent batch: 10 writes + 10 reads done");

        // 清理
        for (int i = 0; i < 10; i++) {
            client.delete(bytes("batch:" + i)).join();
        }
    }


    // ---- 4.错误处理 ------------------------------------------------------------

    private static void errorHandlingDemo(SkiffClient client) {
        // 区分两类错误：
        // - 连接错误/超时 → 返回到future时是CompletionException包装的异常
        // - 业务错误 → SkiffClient内部已经处理（NOT_LEADER自动重试），仅在极少数
        //   （如超过MAX_ATTEMPTS）才以IllegalStateException完成
        client.set(bytes("nonexistent-key-guard"), bytes("x"))
                .exceptionally(err -> {
                    // unwrap CompletionException
                    Throwable cause = err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
                    System.err.println(cause.getClass().getSimpleName() + " set failed: " + cause.getMessage());
                    return null;
                })
                .thenCompose(ignored -> client.get(bytes("nonexistent-key-guard")))
                .whenComplete((opt, err) -> {
                    if (err != null) {
                        System.err.println("get unexpectedly failed: ");
                        err.printStackTrace(System.err);
                    } else {
                        System.out.println("error demo: get = " + opt.map(SkiffClientDemo::str).orElse("(nil)"));
                    }
                })
                .join();

        // 清理
        client.delete(bytes("nonexistent-key-guard")).join();
    }


    // ---- 5.业务封装层 ----------------------------------------------------------

    /**
     * 真实项目里应该把SkiffClient藏在业务类后面，对上层只暴露业务方法。
     * 这个示例展示一个最简的"UserCache"——把byte[]编解码的细节、future链、错误处理
     * 全部封装掉，业务侧只看到 {@code getUser(id)/saveUser(...)}。
     */
    private static void businessLayerDemo(SkiffClient client) {
        UserCache cache = new UserCache(client);

        // 业务侧：拿到的就是Java对象，不是byte[]/Optional<byte[]>/CompletableFuture<byte[]>
        cache.saveUser("evalu", new UserProfile("EvaLu", 30)).join();
        UserProfile evalu = cache.getUser("evalu").join();
        System.out.println("business layer: getUser(evalu) = " + evalu);

        cache.deleteUser("evalu").join();
        System.out.println("business layer: deleted evalu");
    }

    /** 业务对象：纯POJO，不依赖任何RPC概念 */
    public record UserProfile(String name, int age) {
    }

    /**
     * 业务封装示例：所有SkiffClient调用在这里完成，业务侧完全不感知：
     * - key编码策略（这里是"user:" + id）
     * - value序列化（这里是简单的"name|age"文本格式；真实项目会用JSON/protobuf）
     * - 超时与错误处理
     * - 资源管理（SkiffClient 由调用方持有并关闭，业务类不持有连接）
     */
    public static final class UserCache {

        private static final Duration OP_TIMEOUT = Duration.ofSeconds(3);
        private final SkiffClient client;

        public UserCache(SkiffClient client) {
            this.client = client;
        }

        public CompletableFuture<Void> saveUser(String id, UserProfile profile) {
            byte[] key = ("user:" + id).getBytes(StandardCharsets.UTF_8);
            byte[] value = (profile.name() + "|" + profile.age()).getBytes(StandardCharsets.UTF_8);
            return client.set(key, value)
                    .orTimeout(OP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        public CompletableFuture<UserProfile> getUser(String id) {
            byte[] key = ("user:" + id).getBytes(StandardCharsets.UTF_8);
            return client.get(key)
                    .orTimeout(OP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .thenApply(opt -> opt.map(UserCache::decode)
                            .orElseThrow(() -> new IllegalStateException("user not found: " + id)));
        }

        public CompletableFuture<Void> deleteUser(String id) {
            byte[] key = ("user:" + id).getBytes(StandardCharsets.UTF_8);
            return client.delete(key).orTimeout(OP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        private static UserProfile decode(byte[] bytes) {
            String s = new String(bytes, StandardCharsets.UTF_8);
            String[] parts = s.split("\\|", 2);
            return new UserProfile(parts[0], Integer.parseInt(parts[1]));
        }
    }


    // ---- 工具方法 --------------------------------------------------------------

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }
}