package io.github.nitouge.skiff.statemachine;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.snapshot.ByteArraySnapshotReader;
import io.github.nitouge.skiff.raft.snapshot.ByteArraySnapshotWriter;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.raft.ApplyContext;
import io.github.nitouge.skiff.storage.rocksdb.RocksDbStorageEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link KvStateMachine}：崩溃原子的apply、会话去重（幂等INCR）、重开恢复。
 */
class KvStateMachineTest {

    private static StorageEngine open(Path dir) {
        RocksDbStorageEngine engine = new RocksDbStorageEngine();
        engine.open(StorageOptions.createAt(dir));
        return engine;
    }

    @Test
    void appliesWritesReadsBackAndTracksLastApplied(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);
            apply(e, sm, 1, set("a", "1"));
            apply(e, sm, 2, set("b", "2"));
            apply(e, sm, 3, del("a"));

            assertThat(sm.get(utf8("a"))).isEmpty();
            assertThat(sm.get(utf8("b")).map(KvStateMachineTest::str)).contains("2");
            assertThat(sm.lastAppliedIndex()).isEqualTo(3L);
        }
    }

    @Test
    void sessionDedupMakesIncrIdempotentUnderRetry(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);

            byte[] first = apply(e, sm, 1, incr("counter", "client-1", 1));
            assertThat(str(first)).isEqualTo("1");

            // 同一 (client_id, request_id) 重试（如客户端超时重发）——绝不二次INCR。
            byte[] retry = apply(e, sm, 2, incr("counter", "client-1", 1));
            assertThat(str(retry)).as("重试返回缓存结果").isEqualTo("1");
            assertThat(sm.get(utf8("counter")).map(KvStateMachineTest::str)).contains("1");

            // 新的request_id才真正自增。
            byte[] next = apply(e, sm, 3, incr("counter", "client-1", 2));
            assertThat(str(next)).isEqualTo("2");
            assertThat(sm.lastAppliedIndex()).isEqualTo(3L);
        }
    }

    @Test
    void appliedStateSurvivesEngineReopen(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);
            apply(e, sm, 1, set("k", "v"));
            apply(e, sm, 2, incr("n", "c", 1));
        }
        try (StorageEngine e = open(dir)) { // 重建引擎 + 状态机
            KvStateMachine sm = new KvStateMachine(e);
            assertThat(sm.lastAppliedIndex()).isEqualTo(2L);
            assertThat(sm.get(utf8("k")).map(KvStateMachineTest::str)).contains("v");
            assertThat(sm.get(utf8("n")).map(KvStateMachineTest::str)).contains("1");

            // 重启后，已记录的request_id仍去重（防重放双增）。
            byte[] retry = apply(e, sm, 3, incr("n", "c", 1));
            assertThat(str(retry)).isEqualTo("1");
        }
    }

    @Test
    void snapshotRoundTripPreservesDataAndSessionTable(@TempDir Path src, @TempDir Path dst) {
        byte[] snapshot;
        try (StorageEngine e = open(src)) {
            KvStateMachine sm = new KvStateMachine(e);
            apply(e, sm, 1, set("k", "v"));
            apply(e, sm, 2, incr("n", "c", 1)); // 客户端c、request 1 -> 1
            ByteArraySnapshotWriter w = new ByteArraySnapshotWriter();
            sm.takeSnapshot(w);
            snapshot = w.toByteArray();
        }

        // 在全新引擎上restore（模拟被InstallSnapshot的follower）。
        try (StorageEngine e = open(dst)) {
            KvStateMachine sm = new KvStateMachine(e);
            sm.restoreSnapshot(new ByteArraySnapshotReader(snapshot));

            assertThat(sm.lastAppliedIndex()).as("lastApplied 也在 snapshot 内").isEqualTo(2L);
            assertThat(sm.get(utf8("k")).map(KvStateMachineTest::str)).contains("v");
            assertThat(sm.get(utf8("n")).map(KvStateMachineTest::str)).contains("1");

            // snapshot含会话表——重放 (c, request 1) 返回缓存结果、绝不二次INCR。
            byte[] retry = apply(e, sm, 3, incr("n", "c", 1));
            assertThat(str(retry)).as("snapshot含会话表，install后重试不双增").isEqualTo("1");
            assertThat(sm.get(utf8("n")).map(KvStateMachineTest::str)).contains("1");
        }
    }

    @Test
    void incrAtLongMaxValueErrorsInsteadOfWrappingNegative(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);
            apply(e, sm, 1, set("n", Long.toString(Long.MAX_VALUE)));

            // INCR在Long.MAX_VALUE处必须报错（同Redis），绝不静默回绕成Long.MIN_VALUE。
            assertThatThrownBy(() -> apply(e, sm, 2, incr("n", "", 0)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("overflow");

            // 值保持不变（溢出前不改batch）。
            assertThat(sm.get(utf8("n")).map(KvStateMachineTest::str)).contains(Long.toString(Long.MAX_VALUE));
        }
    }

    @Test
    void staleSessionsAreGarbageCollectedByIndex(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);
            // 制造一个远古会话（idx=1）和一个活跃会话（idx=2000）。
            apply(e, sm, 1, incr("k", "stale-client", 1));
            apply(e, sm, 2000, incr("k2", "active-client", 1));

            // 在idx=101376（=1024*99，GC触发点）apply，触发GC：floor=101376-100000=1376，
            // stale-client.lastIndex=1 < floor → 被删；active-client.lastIndex=2000 >= floor → 保留。
            apply(e, sm, 101376, set("trigger", "gc"));

            // 验证：stale会话被删后，相同clientId+reqId不再判REPLAY（重新执行INCR）。
            byte[] retry = apply(e, sm, 101377, incr("k", "stale-client", 1));
            assertThat(str(retry)).isEqualTo("2"); // INCR from 1 -> 2（会话丢失 → 未判重放）

            // active会话仍在：INCR reqId=1仍判REPLAY。
            byte[] activeRetry = apply(e, sm, 101378, incr("k2", "active-client", 1));
            assertThat(str(activeRetry)).isEqualTo("1"); // 返回缓存结果
            assertThat(sm.get(utf8("k2")).map(KvStateMachineTest::str)).contains("1"); // 值不变
        }
    }

    // --- helpers --------------------------------------------------------------

    private static byte[] apply(StorageEngine engine, KvStateMachine sm, long index, KvCommand cmd) {
        try (WriteBatch batch = engine.newWriteBatch()) {
            ApplyContext ctx =
                    new ApplyContext() {
                        @Override
                        public long index() {
                            return index;
                        }

                        @Override
                        public long term() {
                            return 1;
                        }

                        @Override
                        public WriteBatch batch() {
                            return batch;
                        }
                    };
            Object result = sm.apply(ctx, cmd.toByteArray());
            engine.write(batch); // apply循环的角色：提交这一个batch
            return (byte[]) result;
        }
    }

    private static KvCommand set(String k, String v) {
        return KvCommand.newBuilder().setOp(KvOp.SET).setKey(utf8b(k)).setValue(utf8b(v)).build();
    }

    private static KvCommand del(String k) {
        return KvCommand.newBuilder().setOp(KvOp.DEL).setKey(utf8b(k)).build();
    }

    private static KvCommand incr(String k, String clientId, long requestId) {
        return KvCommand.newBuilder()
                .setOp(KvOp.INCR)
                .setKey(utf8b(k))
                .setClientId(clientId)
                .setRequestId(requestId)
                .build();
    }

    private static ByteString utf8b(String s) {
        return ByteString.copyFromUtf8(s);
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }
}
