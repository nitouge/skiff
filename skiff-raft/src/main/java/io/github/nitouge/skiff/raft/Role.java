package io.github.nitouge.skiff.raft;

/**
 * Raft角色，角色状态机。
 */
public enum Role {
    /** 跟随者 */
    FOLLOWER,

    /** 候选者 */
    CANDIDATE,

    /** 领导者 */
    LEADER
}
