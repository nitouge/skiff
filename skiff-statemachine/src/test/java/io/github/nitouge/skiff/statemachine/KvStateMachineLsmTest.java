package io.github.nitouge.skiff.statemachine;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.snapshot.ByteArraySnapshotReader;
import io.github.nitouge.skiff.raft.snapshot.ByteArraySnapshotWriter;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.lsm.LsmStorageEngine;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.raft.ApplyContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link KvStateMachine}（崩溃原子apply、会话去重幂等INCR、含会话表的snapshot）在<b>自研LSM引擎</b>
 * 上行为一致，与 {@code KvStateMachineTest}（RocksDB）逐条对应。证明状态机层是RocksDB→LSM配置翻转、零改动。
 */
class KvStateMachineLsmTest {

    private static StorageEngine open(Path dir) {
        LsmStorageEngine engine = new LsmStorageEngine(new SizeFlushPolicy(4L * 1024 * 1024));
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
            assertThat(sm.get(utf8("b")).map(KvStateMachineLsmTest::str)).contains("2");
            assertThat(sm.lastAppliedIndex()).isEqualTo(3L);
        }
    }

    @Test
    void sessionDedupMakesIncrIdempotentUnderRetry(@TempDir Path dir) {
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);
            assertThat(str(apply(e, sm, 1, incr("counter", "client-1", 1)))).isEqualTo("1");
            assertThat(str(apply(e, sm, 2, incr("counter", "client-1", 1)))).as("重试返回缓存结果").isEqualTo("1");
            assertThat(sm.get(utf8("counter")).map(KvStateMachineLsmTest::str)).contains("1");
            assertThat(str(apply(e, sm, 3, incr("counter", "client-1", 2)))).isEqualTo("2");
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
        try (StorageEngine e = open(dir)) {
            KvStateMachine sm = new KvStateMachine(e);
            assertThat(sm.lastAppliedIndex()).isEqualTo(2L);
            assertThat(sm.get(utf8("k")).map(KvStateMachineLsmTest::str)).contains("v");
            assertThat(sm.get(utf8("n")).map(KvStateMachineLsmTest::str)).contains("1");
            assertThat(str(apply(e, sm, 3, incr("n", "c", 1)))).as("重启后仍去重").isEqualTo("1");
        }
    }

    @Test
    void snapshotRoundTripPreservesDataAndSessionTable(@TempDir Path src, @TempDir Path dst) {
        byte[] snapshot;
        try (StorageEngine e = open(src)) {
            KvStateMachine sm = new KvStateMachine(e);
            apply(e, sm, 1, set("k", "v"));
            apply(e, sm, 2, incr("n", "c", 1));
            ByteArraySnapshotWriter w = new ByteArraySnapshotWriter();
            sm.takeSnapshot(w);
            snapshot = w.toByteArray();
        }
        try (StorageEngine e = open(dst)) {
            KvStateMachine sm = new KvStateMachine(e);
            sm.restoreSnapshot(new ByteArraySnapshotReader(snapshot));
            assertThat(sm.lastAppliedIndex()).isEqualTo(2L);
            assertThat(sm.get(utf8("k")).map(KvStateMachineLsmTest::str)).contains("v");
            assertThat(sm.get(utf8("n")).map(KvStateMachineLsmTest::str)).contains("1");
            assertThat(str(apply(e, sm, 3, incr("n", "c", 1)))).as("snapshot含会话表，重试不双增").isEqualTo("1");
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
            engine.write(batch);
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
