package io.github.nitouge.skiff.common;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EndpointTest {

    @Test
    void parsesHostAndPort() {
        Endpoint e = Endpoint.parse("127.0.0.1:6380");
        assertThat(e.host()).isEqualTo("127.0.0.1");
        assertThat(e.port()).isEqualTo(6380);
        assertThat(e).hasToString("127.0.0.1:6380");
    }

    @Test
    void rejectsMissingPort() {
        assertThatThrownBy(() -> Endpoint.parse("localhost"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void quorumIsMajority() {
        var peers =
                java.util.Map.of(
                        NodeId.of("n1"), new Endpoint("h", 1),
                        NodeId.of("n2"), new Endpoint("h", 2),
                        NodeId.of("n3"), new Endpoint("h", 3));
        assertThat(new ClusterConfig(peers).quorum()).isEqualTo(2);
    }
}
