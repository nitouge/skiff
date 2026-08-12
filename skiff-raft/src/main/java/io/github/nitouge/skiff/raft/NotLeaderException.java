package io.github.nitouge.skiff.raft;

import io.github.nitouge.skiff.common.NodeId;

/**
 * 当向非leader节点 {@code propose} 写入时抛出。携带 {@code leaderHint}（可能为 {@code null}），
 * 供客户端redirect-not-proxy重试。
 */
public final class NotLeaderException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final NodeId leaderHint;

    public NotLeaderException(NodeId leaderHint) {
        super("not leader" + (leaderHint == null ? " (leader unknown)" : ", try " + leaderHint));
        this.leaderHint = leaderHint;
    }

    /** 已知的leader（可能为 {@code null}）。 */
    public NodeId leaderHint() {
        return leaderHint;
    }
}
