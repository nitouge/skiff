package io.github.nitouge.skiff.it;

import io.github.nitouge.skiff.server.NodeConfig;
import io.github.nitouge.skiff.server.SkiffNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 验收（仅凭文档冷启动）：3个 {@link SkiffNode} 由<b>配置</b>装配并启动（自研LSM引擎、真实Netty传输 + RESP
 * 前端、临时数据目录），选出leader、经RESP（裸socket，等价redis-cli）SET/GET成功，随后全部干净关闭。证明
 * config-driven的整套服务器栈可运行——这正是README冷启动所走的路径。外加配置校验。
 */
class ClusterBootstrapTest {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    @Test
    void coldStartThreeNodeClusterElectsLeaderAndServesViaResp(@TempDir Path base) throws Exception {
        int[] ports = freePorts(6);
        int[] raftPorts = {ports[0], ports[1], ports[2]};
        int[] respPorts = {ports[3], ports[4], ports[5]};

        List<SkiffNode> nodes = new ArrayList<>();
        for (int i = 0; i < IDS.size(); i++) {
            nodes.add(new SkiffNode(configFor(i, raftPorts, respPorts, base)));
        }
        nodes.forEach(SkiffNode::start);
        try {
            assertThat(nodes).allSatisfy(n -> assertThat(n.state()).isEqualTo(SkiffNode.State.RUNNING));

            int leader = awaitLeader(respPorts);
            try (RespConn c = RespConn.connect(respPorts[leader])) {
                assertThat(c.call("PING").line).isEqualTo("PONG");
                assertThat(c.call("SET", "k", "hello").line).isEqualTo("OK");
                assertThat(c.bulkText(c.call("GET", "k"))).isEqualTo("hello");
                assertThat(c.call("INCR", "ctr").integer).isEqualTo(1L);
                assertThat(c.call("INCR", "ctr").integer).isEqualTo(2L);
            }
        } finally {
            nodes.forEach(SkiffNode::stop);
        }
        assertThat(nodes).allSatisfy(n -> assertThat(n.state()).isEqualTo(SkiffNode.State.TERMINATED));
    }

    @Test
    void startIsNotIdempotent(@TempDir Path base) throws Exception {
        int[] ports = freePorts(6);
        SkiffNode node = new SkiffNode(configFor(0, new int[]{ports[0], ports[1], ports[2]},
                new int[]{ports[3], ports[4], ports[5]}, base));
        node.start();
        try {
            assertThatThrownBy(node::start).isInstanceOf(IllegalStateException.class);
        } finally {
            node.stop();
        }
    }

    @Test
    void rejectsRespPortCollidingWithRaftPort() {
        Properties p = new Properties();
        p.setProperty("node.id", "n1");
        p.setProperty("node.respPort", "7001"); // = n1的raft端口 → 冲突
        p.setProperty("cluster.peers", "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003");
        assertThatThrownBy(() -> NodeConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("collides");
    }

    // --- helpers --------------------------------------------------------------

    private static NodeConfig configFor(int i, int[] raftPorts, int[] respPorts, Path base) {
        Properties p = new Properties();
        p.setProperty("node.id", IDS.get(i));
        p.setProperty("node.dataDir", base.resolve(IDS.get(i)).toString());
        p.setProperty("node.respPort", Integer.toString(respPorts[i]));
        p.setProperty("node.storageEngine", "lsm"); // 经配置选自研LSM引擎（config-flip，零Raft改动）
        p.setProperty(
                "cluster.peers",
                IDS.get(0) + "=127.0.0.1:" + raftPorts[0] + ","
                        + IDS.get(1) + "=127.0.0.1:" + raftPorts[1] + ","
                        + IDS.get(2) + "=127.0.0.1:" + raftPorts[2]);
        p.setProperty(
                "cluster.respPeers",
                IDS.get(0) + "=127.0.0.1:" + respPorts[0] + ","
                        + IDS.get(1) + "=127.0.0.1:" + respPorts[1] + ","
                        + IDS.get(2) + "=127.0.0.1:" + respPorts[2]);
        return NodeConfig.fromProperties(p);
    }

    private static int awaitLeader(int[] respPorts) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            for (int i = 0; i < respPorts.length; i++) {
                try (RespConn c = RespConn.connect(respPorts[i])) {
                    String info = c.bulkText(c.call("INFO"));
                    if (info != null && info.contains("role:leader")) {
                        return i;
                    }
                } catch (IOException ignore) {
                    // 尚未就绪，继续轮询
                }
            }
            Thread.sleep(150);
        }
        throw new AssertionError("no leader elected within timeout");
    }

    private static int[] freePorts(int n) throws IOException {
        ServerSocket[] sockets = new ServerSocket[n];
        int[] ports = new int[n];
        for (int i = 0; i < n; i++) {
            sockets[i] = new ServerSocket(0);
            ports[i] = sockets[i].getLocalPort();
        }
        for (ServerSocket s : sockets) {
            s.close();
        }
        return ports;
    }

    /** 裸socket的极简RESP2客户端（PING/INFO/SET/GET/INCR）。 */
    private record Reply(char tag, String line, long integer, byte[] bulk) {
    }

    private static final class RespConn implements AutoCloseable {
        private final Socket socket;
        private final OutputStream out;
        private final DataInputStream in;

        private RespConn(Socket socket) throws IOException {
            this.socket = socket;
            this.out = socket.getOutputStream();
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        }

        static RespConn connect(int port) throws IOException {
            Socket s = new Socket("127.0.0.1", port);
            s.setSoTimeout(15_000);
            return new RespConn(s);
        }

        Reply call(String... args) throws IOException {
            StringBuilder sb = new StringBuilder().append('*').append(args.length).append("\r\n");
            for (String a : args) {
                sb.append('$').append(a.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(a).append("\r\n");
            }
            out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
            return read();
        }

        String bulkText(Reply r) {
            return r.bulk() == null ? null : new String(r.bulk(), StandardCharsets.UTF_8);
        }

        private Reply read() throws IOException {
            int tag = in.readByte();
            switch (tag) {
                case '+':
                case '-':
                    return new Reply((char) tag, readLine(), 0, null);
                case ':':
                    return new Reply(':', null, Long.parseLong(readLine()), null);
                case '$': {
                    int len = Integer.parseInt(readLine());
                    if (len < 0) {
                        return new Reply('$', null, 0, null);
                    }
                    byte[] data = new byte[len];
                    in.readFully(data);
                    in.readByte();
                    in.readByte();
                    return new Reply('$', null, 0, data);
                }
                default:
                    throw new IOException("unexpected RESP tag: " + (char) tag);
            }
        }

        private String readLine() throws IOException {
            StringBuilder sb = new StringBuilder();
            int c;
            while ((c = in.read()) != -1) {
                if (c == '\r') {
                    in.read();
                    break;
                }
                sb.append((char) c);
            }
            return sb.toString();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
