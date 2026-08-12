package io.github.nitouge.skiff.raft.memory;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.raft.SnapshotReader;
import io.github.nitouge.skiff.raft.SnapshotWriter;
import io.github.nitouge.skiff.raft.StateMachine;
import io.github.nitouge.skiff.storage.raft.ApplyContext;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * 进程内、基于 {@link Map} 的KV {@link StateMachine}——状态机（复制真实的SET k v并断言收敛，比no-op是更强的信号）。
 *
 * <p>直接写自己的Map（{@code ctx.batch()} 留作接缝）； {@code KvStateMachine} 会基于
 * {@code StorageEngine}、在同一个WriteBatch内协同写data + lastApplied + session-dedup，并实现快照。
 *
 * <p>会话去重（at-most-once）：{@code client_id} 非空时按 (requestId, 结果) 记录，重复/更旧的
 * {@code request_id} 直接返回缓存结果、绝不重复apply（否则重试的INCR会双增）；会话表纳入快照。这让确定性
 * 折磨测试可针对真实的非幂等INCR重试验证线性一致（{@code LinearizabilityChecker.counterModel}）。
 *
 * <p>线程假设：{@link #apply}、{@link #takeSnapshot}、{@link #restoreSnapshot} 全部在单一apply线程上串行执行，
 * 因此 {@code data}/{@code sessions} 用普通 {@link HashMap}、{@code lastApplied} 用非volatile字段即可，无需同步。
 */
public final class InMemoryKvStateMachine implements StateMachine {

    private final Map<ByteString, ByteString> data = new HashMap<>();
    private final Map<String, Session> sessions = new HashMap<>(); // 会话去重（C15）
    private long lastApplied;

    /** 一条会话条目：该客户端最近的request_id及其结果（缓存以便重试时返回、不二次apply）。 */
    private record Session(long requestId, String result) {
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
        if (tracked) {
            Session prev = sessions.get(clientId);
            if (prev != null && cmd.getRequestId() <= prev.requestId()) {
                lastApplied = ctx.index(); // 仍推进lastApplied
                return prev.result(); // 缓存结果，绝不二次apply（防INCR双增）
            }
        }
        Object result =
                switch (cmd.getOp()) {
                    case SET -> {
                        data.put(cmd.getKey(), cmd.getValue());
                        yield "OK";
                    }
                    case DEL -> data.remove(cmd.getKey()) != null ? 1L : 0L;
                    case GET -> data.get(cmd.getKey());
                    case SETNX -> {
                        if (data.containsKey(cmd.getKey())) {
                            yield 0L;
                        }
                        data.put(cmd.getKey(), cmd.getValue());
                        yield 1L;
                    }
                    case INCR -> incr(cmd.getKey());
                    default -> throw new IllegalArgumentException("unsupported op: " + cmd.getOp());
                };
        if (tracked) {
            sessions.put(clientId, new Session(cmd.getRequestId(), String.valueOf(result)));
        }
        lastApplied = ctx.index();
        return result;
    }

    private long incr(ByteString key) {
        long value = 0;
        ByteString current = data.get(key);
        if (current != null) {
            try {
                value = Long.parseLong(current.toStringUtf8());
            } catch (NumberFormatException e) {
                throw new IllegalStateException("value is not an integer");
            }
        }
        value++;
        data.put(key, ByteString.copyFromUtf8(Long.toString(value)));
        return value;
    }

    /** 测试/读路径辅助：当前值（如果存在）。 */
    public Optional<ByteString> get(ByteString key) {
        return Optional.ofNullable(data.get(key));
    }

    public int size() {
        return data.size();
    }

    /** 已排序的 {@code key=value} 摘要（用于跨节点的“状态机收敛”断言）。 */
    public String digest() {
        return data.entrySet().stream()
                .map(e -> e.getKey().toStringUtf8() + "=" + e.getValue().toStringUtf8())
                .sorted()
                .collect(java.util.stream.Collectors.joining(","));
    }

    @Override
    public void takeSnapshot(SnapshotWriter writer) {
        try (DataOutputStream out = new DataOutputStream(writer.stream())) {
            out.writeLong(lastApplied);
            out.writeInt(data.size());
            for (Map.Entry<ByteString, ByteString> e : data.entrySet()) {
                byte[] k = e.getKey().toByteArray();
                byte[] v = e.getValue().toByteArray();
                out.writeInt(k.length);
                out.write(k);
                out.writeInt(v.length);
                out.write(v);
            }
            // 会话去重表（C15：snapshot必须含会话表，否则install后重试的非幂等INCR会重复应用）。
            out.writeInt(sessions.size());
            for (Map.Entry<String, Session> e : sessions.entrySet()) {
                byte[] cid = e.getKey().getBytes(StandardCharsets.UTF_8);
                byte[] res = e.getValue().result().getBytes(StandardCharsets.UTF_8);
                out.writeInt(cid.length);
                out.write(cid);
                out.writeLong(e.getValue().requestId());
                out.writeInt(res.length);
                out.write(res);
            }
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException("takeSnapshot failed", e);
        }
    }

    @Override
    public void restoreSnapshot(SnapshotReader reader) {
        try (DataInputStream in = new DataInputStream(reader.stream())) {
            data.clear();
            sessions.clear();
            lastApplied = in.readLong();
            int n = in.readInt();
            for (int i = 0; i < n; i++) {
                byte[] k = new byte[in.readInt()];
                in.readFully(k);
                byte[] v = new byte[in.readInt()];
                in.readFully(v);
                data.put(ByteString.copyFrom(k), ByteString.copyFrom(v));
            }
            int sn = in.readInt();
            for (int i = 0; i < sn; i++) {
                byte[] cid = new byte[in.readInt()];
                in.readFully(cid);
                long rid = in.readLong();
                byte[] res = new byte[in.readInt()];
                in.readFully(res);
                sessions.put(new String(cid, StandardCharsets.UTF_8), new Session(rid, new String(res, StandardCharsets.UTF_8)));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("restoreSnapshot failed", e);
        }
    }

    @Override
    public long lastAppliedIndex() {
        return lastApplied;
    }
}
