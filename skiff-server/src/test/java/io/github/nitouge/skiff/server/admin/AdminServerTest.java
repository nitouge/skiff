package io.github.nitouge.skiff.server.admin;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.server.NodeConfig;
import io.github.nitouge.skiff.server.SkiffNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AdminServer单元测试：单节点RaftNode（内存后端、无磁盘/网络），port=0（OS分配），
 * 验证各HTTP端点的路由/序列化/状态快照读取。不触碰持久化或集群传输。
 */
class AdminServerTest {

    private static final NodeId SELF = NodeId.of("n1");
    private static final ClusterConfig CLUSTER = new ClusterConfig(Map.of(SELF, new Endpoint("127.0.0.1", 7001)));

    private RaftNode raftNode;
    private AdminServer admin;
    private SimpleMeterRegistry registry;
    private SkiffNode owner;
    private int port;

    @BeforeEach
    void setUp() {
        // 单节点集群：内存后端,start后一个选举超时内自选为leader
        raftNode = new RaftNode(SELF, CLUSTER);
        raftNode.start();

        registry = new SimpleMeterRegistry();
        registry.counter("raft.propose.total").increment(5);

        Map<NodeId, Endpoint> respPeers = new LinkedHashMap<>();
        respPeers.put(SELF, new Endpoint("127.0.0.1", 6380));

        // SkiffNode仅用于state()查询; 不start()——它需要全套存储/RPC组件
        owner = new SkiffNode(new NodeConfig(
                SELF,
                CLUSTER,
                Path.of("data/test"),
                6380,
                0,
                "lsm",
                Map.of(),
                RaftTiming.defaults(),
                false)
        );

        admin = new AdminServer(0, raftNode, SELF, CLUSTER, respPeers, registry, owner);
        admin.start();
        port = admin.boundPort();
    }

    @AfterEach
    void tearDown() {
        admin.close();
        raftNode.stop();
        registry.close();
    }

    @Test
    void leader_returnsSelfAsLeader() throws Exception {
        waitForLeader();
        String body = get("/leader");
        assertThat(body).contains("\"leaderId\":\"n1\"");
        assertThat(body).contains("\"role\":\"LEADER\"");
        assertThat(body).contains("\"leaderResp\":\"127.0.0.1:6380\"");
    }

    @Test
    void status_containsExpectedFields() throws Exception {
        waitForLeader();
        String body = get("/status");
        assertThat(body).contains("\"self\":\"n1\"");
        assertThat(body).contains("\"role\":\"LEADER\"");
        assertThat(body).contains("\"term\":");
        assertThat(body).contains("\"commitIndex\":");
        assertThat(body).contains("\"voters\":[\"n1\"]");
        assertThat(body).contains("\"peers\":[");
        assertThat(body).contains("\"quorum\":1");
    }

    @Test
    void healthz_returns503WhenNotRunning() throws Exception {
        // owner未start→state()==NEW→503(模拟"节点还在启动中")
        HttpResponse<String> resp = httpClient().send(
                HttpRequest.newBuilder(uri("/healthz")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(503);
        assertThat(resp.body()).contains("\"state\":\"NEW\"");
    }

    @Test
    void metrics_returnsCounterText() throws Exception {
        String body = get("/metrics");
        assertThat(body).contains("raft_propose_total");
    }

    @Test
    void unknownPath_returns404() throws Exception {
        HttpResponse<String> resp = httpClient().send(
                HttpRequest.newBuilder(uri("/nonexist")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(404);
        assertThat(resp.body()).contains("not found");
    }

    @Test
    void root_returnsEndpointList() throws Exception {
        String body = get("/");
        assertThat(body).contains("/leader");
        assertThat(body).contains("/status");
    }

    // ---- helpers ----------------------------------------------------------------

    /** 单节点集群选举极快;最多等5秒。 */
    private void waitForLeader() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (System.currentTimeMillis() < deadline) {
            if (raftNode.leaderId() != null) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("single-node did not elect leader in time");
    }

    private String get(String path) throws IOException, InterruptedException {
        HttpResponse<String> resp = httpClient().send(
                HttpRequest.newBuilder(uri(path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(200);
        return resp.body();
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private static HttpClient httpClient() {
        return HttpClient.newHttpClient();
    }
}
