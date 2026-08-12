package io.github.nitouge.skiff.it;

import io.github.nitouge.skiff.common.NodeId;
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

/**
 * 验收（运行时成员变更，真实Netty端到端）：弥补audit指出的“算法只在sim可达、未为运行中的服务器接线”
 * 缺口。本测试在<b>真实Netty传输 + LSM引擎</b>的运行集群上，证明成员变更<b>真正可达且正确</b>：
 *
 * <ol>
 *   <li>冷启动3节点 {n1,n2,n3}、选出leader、SET一批key。
 *   <li>另起一个 <b>join 模式</b>的空节点n4（空bootstrap配置 → 绝不竞选），经leader的RESP管理命令
 *       {@code ADDNODE n4 host port} 加入：leader经<b>动态更新的传输层</b>路由到n4，n4作为learner追赶、追平后被提升为
 *       voter（endpoint随复制的CONFIG传播给全体）。
 *   <li>把leadership <b>转移给n4</b>：证明运行时新增的节点能成为leader并路由到全体peer（端到端验证endpoint传播——
 *       正是audit的两个HIGH发现：“NettyRaftTransport无法路由到运行时新增节点”“ConfigurationEntry只携带id”）。
 *       经n4回全部ey，数据无损。
 *   <li>经n4的 {@code REMOVENODE} 移除原leader并停其进程；集群（含n4）继续提交新写。
 * </ol>
 */
class MembershipChangeClusterIT {

    @Test
    void addsAndRemovesNodesAtRuntimeOverRealNetty(@TempDir Path base) throws Exception {
        int[] ports = freePorts(8);
        int[] raft = {ports[0], ports[1], ports[2], ports[3]};
        int[] resp = {ports[4], ports[5], ports[6], ports[7]};
        String allResp = respPeerSpec(resp); // 4节点的RESP端点（供-MOVED解析任一leader）

        List<SkiffNode> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            nodes.add(new SkiffNode(initialConfig(i, raft, resp, allResp, base))); // n1,n2,n3：初始集群
        }
        nodes.add(new SkiffNode(joinConfig(3, raft, resp, allResp, base))); // n4：join模式（空bootstrap）

        nodes.forEach(SkiffNode::start);
        SkiffNode n4 = nodes.get(3);
        try {
            // 1) 初始集群选出leader、写入数据。
            int leaderIdx = awaitLeader(resp, 0, 3);
            try (RespConn c = RespConn.connect(resp[leaderIdx])) {
                assertThat(c.call("SET", "k1", "v1").line).isEqualTo("OK");
                assertThat(c.call("SET", "k2", "v2").line).isEqualTo("OK");
                assertThat(c.call("SET", "k3", "v3").line).isEqualTo("OK");
            }
            SkiffNode leader = nodes.get(leaderIdx);
            NodeId oldLeaderId = NodeId.of("n" + (leaderIdx + 1));

            // 2) 经RESP管理命令把n4加入运行中的集群（leader路由到运行时新增的节点 → learner追赶 → 提升为voter）。
            try (RespConn c = RespConn.connect(resp[leaderIdx])) {
                Reply r = c.call("ADDNODE", "n4", "127.0.0.1", Integer.toString(raft[3]));
                assertThat(r.tag).as("ADDNODE应 +OK（提升CONFIG已提交）").isEqualTo('+');
            }
            awaitVoter(leader, "n4", true); // n4出现在leader的生效配置
            awaitVoter(n4, "n4", true); // n4自己也学到了把它纳入的CONFIG（成为voter）

            // 3) 把leadership转移给运行时新增的n4，证明它能领导并路由到全体peer；经n4读回全部数据。
            leader.raftNode().transferLeadership(NodeId.of("n4"));
            int n4Idx = awaitLeader(resp, 3, 4); // 等n4成为leader
            assertThat(n4Idx).isEqualTo(3);
            try (RespConn c = RespConn.connect(resp[3])) {
                assertThat(c.bulkText(c.call("GET", "k1"))).as("n4作为新leader线性一致读回k1").isEqualTo("v1");
                assertThat(c.bulkText(c.call("GET", "k2"))).isEqualTo("v2");
                assertThat(c.bulkText(c.call("GET", "k3"))).isEqualTo("v3");
            }

            // 4) 经n4（新leader）移除原leader，并停其进程；集群（含n4）继续提交新写。
            try (RespConn c = RespConn.connect(resp[3])) {
                Reply r = c.call("REMOVENODE", oldLeaderId.value());
                assertThat(r.tag).as("REMOVENODE应 +OK").isEqualTo('+');
            }
            awaitVoter(n4, oldLeaderId.value(), false); // 原leader已移出配置
            nodes.get(leaderIdx).stop(); // 退役被移除的节点

            try (RespConn c = RespConn.connect(resp[3])) {
                assertThat(c.call("SET", "k4", "v4").line).as("移除后集群仍能提交").isEqualTo("OK");
                assertThat(c.bulkText(c.call("GET", "k4"))).isEqualTo("v4");
            }
        } finally {
            nodes.forEach(SkiffNode::stop); // stop幂等：已停的节点直接返回
        }
    }

    // --- helpers --------------------------------------------------------------

    private static NodeConfig initialConfig(int i, int[] raft, int[] resp, String allResp, Path base) {
        Properties p = baseProps(i, resp, base);
        p.setProperty(
                "cluster.peers",
                "n1=127.0.0.1:" + raft[0] + ",n2=127.0.0.1:" + raft[1] + ",n3=127.0.0.1:" + raft[2]);
        p.setProperty("cluster.respPeers", allResp);
        return NodeConfig.fromProperties(p);
    }

    /** n4：join模式——cluster.peers仅含自身（空bootstrap voter集 → 绝不竞选，待leader经成员变更纳入）。 */
    private static NodeConfig joinConfig(int i, int[] raft, int[] resp, String allResp, Path base) {
        Properties p = baseProps(i, resp, base);
        p.setProperty("node.join", "true");
        p.setProperty("cluster.peers", "n4=127.0.0.1:" + raft[3]);
        p.setProperty("cluster.respPeers", allResp);
        return NodeConfig.fromProperties(p);
    }

    private static Properties baseProps(int i, int[] resp, Path base) {
        String id = "n" + (i + 1);
        Properties p = new Properties();
        p.setProperty("node.id", id);
        p.setProperty("node.dataDir", base.resolve(id).toString());
        p.setProperty("node.respPort", Integer.toString(resp[i]));
        p.setProperty("node.storageEngine", "lsm"); // 真实自研LSM引擎，无native依赖
        return p;
    }

    private static String respPeerSpec(int[] resp) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < resp.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("n").append(i + 1).append("=127.0.0.1:").append(resp[i]);
        }
        return sb.toString();
    }

    /** 在 {@code [from,to)} 段的RESP端口里轮询，返回第一个自报 {@code role:leader} 的索引。 */
    private static int awaitLeader(int[] resp, int from, int to) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            for (int i = from; i < to; i++) {
                try (RespConn c = RespConn.connect(resp[i])) {
                    String info = c.bulkText(c.call("INFO"));
                    if (info != null && info.contains("role:leader")) {
                        return i;
                    }
                } catch (IOException ignore) {
                    // 尚未就绪
                }
            }
            Thread.sleep(150);
        }
        throw new AssertionError("no leader in resp ports [" + from + "," + to + ") within timeout");
    }

    /** 轮询直到 {@code node} 的生效配置投票者集合 {@code contains(id) == expected}（在调度线程上读取一致）。 */
    private static void awaitVoter(SkiffNode node, String id, boolean expected) throws Exception {
        NodeId target = NodeId.of(id);
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            boolean present = node.raftNode().onLoop(() -> node.raftNode().currentVoters().contains(target)).get();
            if (present == expected) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError(
                "voter " + id + " expected " + (expected ? "present" : "absent") + " on " + node.id() + " within timeout");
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

    /** 裸socket的极简RESP2客户端（与ClusterBootstrapTest同构）。 */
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
            s.setSoTimeout(20_000);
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
