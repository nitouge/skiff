package io.github.nitouge.skiff.client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * 交互式命令行工具——用 {@link SkiffClient}（原生protobuf envelope协议）连接Skiff集群的Raft端口。
 *
 * <p>类似redis-cli的交互体验，但底层走的是Raft端口（{@code cluster.peers} 里的7001/7002/7003），
 * 不是RESP端口（6380）。可用来验证SkiffClient的redirect-not-proxy、LeaderCache、backoff重试等机制。
 *
 * <h2>启动方式</h2>
 *
 * <pre>
 * # 方式1：直接指定peers连接串
 * ./gradlew :skiff-client:run --args="n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"
 *
 * # 方式2：复用节点properties配置文件（读其中的cluster.peers）
 * ./gradlew :skiff-client:run --args="config/n1.properties"
 * </pre>
 *
 * <h2>支持的命令</h2>
 *
 * <pre>
 * skiff&gt; set hello world
 * OK
 * skiff&gt; get hello
 * "world"
 * skiff&gt; del hello
 * OK
 * skiff&gt; get hello
 * (nil)
 * skiff&gt; quit
 * </pre>
 */
public final class SkiffCli {

    private static final long TIMEOUT_SECONDS = 10;

    private SkiffCli() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("Usage: SkiffCli <peers-spec | config.properties>");
            System.err.println();
            System.err.println("Examples:");
            System.err.println("  peers-spec:  n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003");
            System.err.println("  config file: config/n1.properties");
            System.exit(2);
            return;
        }

        SkiffClient client = createClient(args[0]);
        System.out.println("Connected via SkiffClient (Raft port, protobuf envelope protocol).");
        System.out.println("Type 'help' for commands, 'quit' to exit.");
        System.out.println();

        try (client; BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while (true) {
                System.out.print("skiff> ");
                System.out.flush();
                line = reader.readLine();
                if (line == null) {
                    break; // EOF
                }
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }
                try {
                    if (!dispatch(client, line)) {
                        break;
                    }
                } catch (Exception e) {
                    System.out.println("(error) " + e.getMessage());
                }
            }
        }
        System.out.println("Bye.");
    }

    /**
     * 分发单条命令。返回false表示退出。
     */
    private static boolean dispatch(SkiffClient client, String line) throws Exception {
        String[] parts = line.split("\\s+", 3);
        String cmd = parts[0].toLowerCase();

        switch (cmd) {
            case "quit", "exit" -> {
                return false;
            }
            case "set" -> {
                requireArgs(parts, 3, "set <key> <value>");
                client.set(bytes(parts[1]), bytes(parts[2])).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                System.out.println("OK");
            }
            case "get" -> {
                requireArgs(parts, 2, "get <key>");
                Optional<byte[]> val = client.get(bytes(parts[1])).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (val.isPresent()) {
                    System.out.println("\"" + str(val.get()) + "\"");
                } else {
                    System.out.println("(nil)");
                }
            }
            case "del", "delete" -> {
                requireArgs(parts, 2, "del <key>");
                client.delete(bytes(parts[1])).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                System.out.println("OK");
            }
            case "incr" -> {
                requireArgs(parts, 2, "incr <key>");
                long val = client.incr(bytes(parts[1])).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                System.out.println("(integer) " + val);
            }
            case "setnx" -> {
                requireArgs(parts, 3, "setnx <key> <value>");
                boolean written = client.setnx(bytes(parts[1]), bytes(parts[2])).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                System.out.println("(integer) " + (written ? 1 : 0));
            }
            case "help" -> {
                System.out.println("Commands:");
                System.out.println("  set <key> <value>    Set key to value");
                System.out.println("  get <key>            Get value of key");
                System.out.println("  del <key>            Delete key");
                System.out.println("  incr <key>           Atomically increment integer value");
                System.out.println("  setnx <key> <value>  Set only if key does not exist");
                System.out.println("  quit                 Exit");
            }
            default -> System.out.println("(error) unknown command '" + cmd + "'. Type 'help'.");
        }
        return true;
    }

    private static SkiffClient createClient(String arg) {
        // peers spec 格式: "id=host:port,id=host:port,..."
        // properties 文件: 一个路径（不含逗号，通常以 .properties 结尾）
        //
        // 判别策略：含逗号 或 含 "=" 但不像文件路径 → 当 peers spec；
        //           其余当文件路径。Windows 上对含 ":" 的字符串调 Path.of() 会炸，
        //           所以 peers spec 绝对不能走 Path.of()。
        if (looksLikePeersSpec(arg)) {
            return SkiffClient.connect(arg);
        }
        Path path = Path.of(arg).toAbsolutePath();
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException(
                    "Config file not found: " + path + "\n"
                            + "Hint: use absolute path, or pass peers spec directly:\n"
                            + "  n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003");
        }
        return SkiffClient.fromProperties(path);
    }

    /**
     * 简单启发式：含 "=" 且含 ":" 或含逗号 → 几乎确定是 peers spec（如 n1=127.0.0.1:7001,...）。
     * 纯文件路径不会同时有 "=" 和 ":"（Windows 盘符冒号只在 pos 1）。
     */
    private static boolean looksLikePeersSpec(String arg) {
        if (!arg.contains("=")) {
            return false; // 无 "=" → 肯定是文件路径
        }
        // "n1=127.0.0.1:7001" 同时含 "=" 和 ":"（排除仅 C:\... 这种 pos-1 冒号）
        int colonIdx = arg.indexOf(':');
        if (colonIdx > 1) {
            return true; // 冒号在 pos>1，不是 Windows 盘符
        }
        // 含逗号（多节点 spec）
        return arg.contains(",");
    }

    private static void requireArgs(String[] parts, int min, String usage) {
        if (parts.length < min) {
            throw new IllegalArgumentException("Usage: " + usage);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }
}
