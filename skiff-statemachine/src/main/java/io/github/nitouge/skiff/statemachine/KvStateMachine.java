package io.github.nitouge.skiff.statemachine;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.raft.SnapshotReader;
import io.github.nitouge.skiff.raft.SnapshotWriter;
import io.github.nitouge.skiff.raft.StateMachine;
import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.KeyValueIterator;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.raft.ApplyContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;

/**
 * KV状态机：基于 {@link StorageEngine}（{@code kv-data} CF）。{@link #apply} 把<b>用户数据 +
 * {@code lastApplied} + 每客户端会话去重条目</b>写入同一个 {@link ApplyContext#batch()}，
 * 由apply循环一次提交（已sync）——崩溃原子且幂等。
 *
 * <p>会话去重（at-most-once）：每个 {@code client_id} 记录其最近 {@code request_id} 与结果；
 * 收到重复或更旧的 {@code request_id} 时<b>绝不重复apply</b>（否则重试的INCR会双增），直接返回缓存结果。
 *
 * <p>kv-data CF内按1字节前缀分区：数据/会话/lastApplied互不冲突。快照（含会话表）。
 *
 * <p><b>会话值格式</b>：{@code [8B maxReqId][8B lastIndex][result]}；{@code lastIndex} 是该会话最近
 * 一次apply时的Raft index，用于确定性GC，仅淘汰{@code currentIndex - lastIndex > SESSION_TTL_INDICES}
 * 的会话。触发条件 {@code index % SESSION_GC_INTERVAL == 0} 与淘汰判据全部基于复制状态（无时钟/随机），
 * 各副本对同一log序列做出一致的GC决策。
 */
public final class KvStateMachine implements StateMachine {

    private static final Logger log = LoggerFactory.getLogger(KvStateMachine.class);

    private static final String CF = "kv-data";
    private static final byte PREFIX_DATA = 0x01;
    private static final byte PREFIX_SESSION = 0x02;
    private static final byte[] KEY_LAST_APPLIED = {0x00};

    /** 会话值前缀长度：8B maxReqId + 8B lastIndex。 */
    private static final int SESSION_META_LEN = 16;

    /** 每多少条apply触发一次GC扫描（确定性：以index为刻度）。 */
    private static final long SESSION_GC_INTERVAL = 1024L;

    /** 会话超过多少index未活动即视为可淘汰。10万index ≫ 任何真实客户端重试窗口。 */
    private static final long SESSION_TTL_INDICES = 100_000L;

    private static final byte[] OK = "OK".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ONE = "1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ZERO = "0".getBytes(StandardCharsets.UTF_8);

    private final StorageEngine engine;
    private final ColumnFamilyHandle cf;

    public KvStateMachine(StorageEngine engine) {
        this.engine = engine;
        this.cf = engine.columnFamily(CF);
        log.info("KvStateMachine opened (lastApplied={})", lastAppliedIndex());
    }

    @Override
    public Object apply(ApplyContext ctx, byte[] command) {
        KvCommand cmd;
        try {
            cmd = KvCommand.parseFrom(command);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("invalid KvCommand payload", e);
        }

        String clientId = cmd.getClientId();
        boolean tracked = !clientId.isEmpty();
        byte[] sessionKey = tracked ? prefixed(PREFIX_SESSION, clientId.getBytes(StandardCharsets.UTF_8)) : null;

        // at-most-once：重复/更旧request_id → 返回缓存结果，不再apply（防INCR双增）。
        if (tracked) {
            byte[] session = engine.get(cf, sessionKey);
            if (session != null) {
                long storedMaxReqId = ByteBuffer.wrap(session, 0, 8).getLong();
                if (cmd.getRequestId() <= storedMaxReqId) {
                    writeLastApplied(ctx); // 仍推进lastApplied
                    log.debug("KvStateMachine apply idx={} op={} REPLAY (client={} reqId={})",
                            ctx.index(), cmd.getOp(), clientId, cmd.getRequestId());
                    return Arrays.copyOfRange(session, SESSION_META_LEN, session.length);
                }
            }
        }

        WriteBatch batch = ctx.batch();
        byte[] result = applyWrite(cmd, batch);

        if (tracked) {
            byte[] sessionValue = ByteBuffer.allocate(SESSION_META_LEN + result.length)
                    .putLong(cmd.getRequestId())
                    .putLong(ctx.index()) // stamp last write index（确定性GC判据）
                    .put(result)
                    .array();
            batch.put(cf, sessionKey, sessionValue);
        }
        writeLastApplied(ctx);
        // 确定性GC：每SESSION_GC_INTERVAL条apply触发一次扫描；淘汰lastIndex < currentIndex - TTL的会话。
        // 全部落进同一个apply batch——崩溃原子、随Raft复制，各副本对同一log序列做出一致决策。
        if (ctx.index() > 0 && ctx.index() % SESSION_GC_INTERVAL == 0) {
            sweepStaleSessions(batch, ctx.index());
        }
        log.debug("KvStateMachine apply idx={} op={} keyLen={} (client={} reqId={})",
                ctx.index(), cmd.getOp(), cmd.getKey().size(),
                tracked ? clientId : "-", tracked ? cmd.getRequestId() : -1);
        return result;
    }

    private byte[] applyWrite(KvCommand cmd, WriteBatch batch) {
        byte[] key = prefixed(PREFIX_DATA, cmd.getKey().toByteArray());
        return switch (cmd.getOp()) {
            case SET -> {
                batch.put(cf, key, cmd.getValue().toByteArray());
                yield OK;
            }
            case DEL -> {
                boolean existed = engine.get(cf, key) != null;
                batch.delete(cf, key);
                yield existed ? ONE : ZERO;
            }
            case SETNX -> {
                if (engine.get(cf, key) != null) {
                    yield ZERO;
                }
                batch.put(cf, key, cmd.getValue().toByteArray());
                yield ONE;
            }
            case INCR -> {
                long value = 0;
                byte[] current = engine.get(cf, key);
                if (current != null) {
                    try {
                        value = Long.parseLong(new String(current, StandardCharsets.UTF_8));
                    } catch (NumberFormatException e) {
                        throw new IllegalStateException("value is not an integer");
                    }
                }
                long incremented;
                try {
                    incremented = Math.addExact(value, 1); // 绝不静默回绕：Long.MAX_VALUE+1 → 报错（同Redis语义）
                } catch (ArithmeticException e) {
                    throw new IllegalStateException("increment or decrement would overflow");
                }
                byte[] next = Long.toString(incremented).getBytes(StandardCharsets.UTF_8);
                batch.put(cf, key, next);
                yield next;
            }
            default -> throw new IllegalArgumentException("unsupported op: " + cmd.getOp());
        };
    }

    private void writeLastApplied(ApplyContext ctx) {
        ctx.batch().put(cf, KEY_LAST_APPLIED, ByteBuffer.allocate(8).putLong(ctx.index()).array());
    }

    /**
     * 扫描 {@code [PREFIX_SESSION, PREFIX_SESSION+1)} 区间，对 {@code currentIndex - lastIndex > TTL} 的
     * 旧会话下发 {@code delete} 到同一batch。淘汰判据纯由当前index和entry内嵌的lastIndex决定（确定性）。
     *
     * <p>取舍：TTL=10万index、触发间隔1024index，对活跃客户端永不误删（最坏情况：丢了会话记忆 → 一次重试
     * 重复执行；SET幂等无害，INCR在TTL内本就到不了）。扫描成本O(会话数)，被1024摊薄。
     */
    private void sweepStaleSessions(WriteBatch batch, long currentIndex) {
        long floor = currentIndex - SESSION_TTL_INDICES;
        if (floor < 0) {
            return; // 集群尚未累积足够index：永不淘汰
        }
        // 迭代PREFIX_SESSION区间：键首字节为0x02，next()跨过0x03前缀（KEY_LAST_APPLIED）即离开。
        int deleted = 0;
        try (KeyValueIterator it = engine.newIterator(cf)) {
            it.seek(new byte[]{PREFIX_SESSION});
            while (it.isValid()) {
                byte[] k = it.key();
                if (k.length < 1 || k[0] != PREFIX_SESSION) {
                    break;
                }
                byte[] v = it.value();
                long entryLastIndex = ByteBuffer.wrap(v, 8, 8).getLong();
                if (entryLastIndex < floor) {
                    batch.delete(cf, k);
                    deleted++;
                }
                it.next();
            }
        } catch (RuntimeException e) {
            // 扫描失败：保守地跳过本轮GC（不阻塞当前apply）；下次触发点再试。
            log.warn("KvStateMachine sweepStaleSessions failed at idx={}: {}", currentIndex, e.toString());
            return;
        }
        if (deleted > 0) {
            log.debug("KvStateMachine sweepStaleSessions idx={} floor={} deleted={}", currentIndex, floor, deleted);
        }
    }

    /** 读路径（leader本地读；ReadIndex实现线性一致）。 */
    public Optional<byte[]> get(byte[] userKey) {
        return Optional.ofNullable(engine.get(cf, prefixed(PREFIX_DATA, userKey)));
    }

    @Override
    public long lastAppliedIndex() {
        byte[] v = engine.get(cf, KEY_LAST_APPLIED);
        return v == null ? 0 : ByteBuffer.wrap(v).getLong();
    }

    /**
     * 序列化整个 {@code kv-data} CF——<b>data + 会话去重表 + lastApplied</b> 三者都在内（snapshot必须含会话表，
     * 否则install后被重试的非幂等操作会重复应用）。在apply线程上内联执行，此时状态机静默，迭代得到一致快照。
     * 格式：重复 {@code [keyLen][key][valLen][val]}，以 {@code keyLen == -1} 收尾。
     */
    @Override
    public void takeSnapshot(SnapshotWriter writer) {
        int count = 0;
        try (DataOutputStream out = new DataOutputStream(writer.stream());
             KeyValueIterator it = engine.newIterator(cf)) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                byte[] k = it.key();
                byte[] v = it.value();
                out.writeInt(k.length);
                out.write(k);
                out.writeInt(v.length);
                out.write(v);
                count++;
            }
            out.writeInt(-1);
            out.flush();
        } catch (IOException e) {
            throw new StorageException("takeSnapshot failed", e);
        }
        log.info("KvStateMachine takeSnapshot: wrote {} entries", count);
    }

    /**
     * 用snapshot字节重建状态机：在<b>同一个已sync的batch</b> 内先清空整个CF（data/session/lastApplied
     * 三个前缀均落在 {@code [0x00, 0x03)}）再装载——清空+装载崩溃原子。restore后 {@link #lastAppliedIndex()}
     * 即为snapshot的last_included_index（lastApplied也在snapshot内）。
     */
    @Override
    public void restoreSnapshot(SnapshotReader reader) {
        WriteBatch batch = engine.newWriteBatch();
        int count = 0;
        try (DataInputStream in = new DataInputStream(reader.stream())) {
            batch.deleteRange(cf, new byte[]{0x00}, new byte[]{0x03});
            int len;
            while ((len = in.readInt()) != -1) {
                byte[] k = new byte[len];
                in.readFully(k);
                byte[] v = new byte[in.readInt()];
                in.readFully(v);
                batch.put(cf, k, v);
                count++;
            }
            engine.write(batch);
        } catch (IOException e) {
            throw new StorageException("restoreSnapshot failed", e);
        } finally {
            batch.close();
        }
        log.info("KvStateMachine restoreSnapshot: loaded {} entries (lastApplied={})", count, lastAppliedIndex());
    }

    private static byte[] prefixed(byte prefix, byte[] key) {
        byte[] out = new byte[1 + key.length];
        out[0] = prefix;
        System.arraycopy(key, 0, out, 1, key.length);
        return out;
    }
}
