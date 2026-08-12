package io.github.nitouge.skiff.testkit;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Porcupine风格（Wing-Gong-Lowe）的线性一致性检查器——<b>证伪器（falsifier）</b>，提前到此以便都能针对它验证。
 *
 * <p>给定一段并发历史（每个操作带call/return时刻），判断是否存在一个满足<b>实时序</b>（A.return &lt;
 * B.call ⇒ A在B之前）且被KV顺序模型接受的线性化顺序。算法用“线性化最小操作 → 递归 → 回溯”，并用
 * (已线性化集合, 模型状态) 记忆化剪枝。
 *
 * <p>模型：状态为 {@code Map<key,value>}；WRITE覆盖并恒被接受；READ仅当读到的值等于当前状态值时被接受
 * （陈旧读因此无法线性化 → 标记为违例）。
 */
public final class LinearizabilityChecker {

    public enum OpType {
        WRITE,
        READ,
        INCR
    }

    /**
     * 一次操作。{@code process}=客户端；READ的 {@code value} 为读到的值（{@code null}=不存在）；
     * {@code callTime < returnTime}。
     */
    public record Op(
            String process, OpType type, String key, String value, long callTime, long returnTime) {

        public static Op write(String process, String key, String value, long call, long ret) {
            return new Op(process, OpType.WRITE, key, value, call, ret);
        }

        public static Op read(String process, String key, String value, long call, long ret) {
            return new Op(process, OpType.READ, key, value, call, ret);
        }

        /** 一次INCR：{@code value} 为客户端观测到的自增后值（字符串）。用于 {@link #counterModel()}。 */
        public static Op incr(String process, String key, String value, long call, long ret) {
            return new Op(process, OpType.INCR, key, value, call, ret);
        }
    }

    public record Result(boolean linearizable) {
    }

    /**
     * 可插拔的顺序模型 (sequential model) SPI：把“某操作能否从当前状态接受 + 接受后的新状态”从检查器
     * 算法中解耦。状态对象必须实现值相等（{@code equals}/{@code hashCode}）以支持 (已线性化集合, 状态) 记忆化。
     */
    public interface Model {
        /** 初始状态。 */
        Object initial();

        /** 若 {@code op} 可从 {@code state} 接受，返回结果状态；否则返回 {@code null}（拒绝）。 */
        Object step(Object state, Op op);
    }

    /** 寄存器模型：WRITE恒接受并覆盖；READ仅当读到的值等于当前值时接受。 */
    public static Model registerModel() {
        return new Model() {
            @Override
            public Object initial() {
                return new HashMap<String, String>();
            }

            @Override
            @SuppressWarnings("unchecked")
            public Object step(Object state, Op op) {
                Map<String, String> s = (Map<String, String>) state;
                if (op.type() == OpType.WRITE) {
                    Map<String, String> ns = new HashMap<>(s);
                    ns.put(op.key(), op.value());
                    return ns;
                }
                if (op.type() == OpType.READ) {
                    return Objects.equals(s.get(op.key()), op.value()) ? s : null;
                }
                throw new IllegalArgumentException("register model does not support " + op.type());
            }
        };
    }

    /**
     * 计数器模型（非幂等 read-modify-write）：每个key一个计数器。INCR仅当其返回值恰为<b>当前值 + 1</b> 时接受
     * ——故一个被<b>双重应用</b>的INCR（返回值跳变、跳过某个值）无法线性化，正是重试的INCR绝不可双增
     * 要捕获的。READ仅当读到的值等于当前计数器（未自增过的key视作不存在，值为 {@code null}）。{@code op.value()}
     * 为客户端观测到的字符串值。
     */
    public static Model counterModel() {
        return new Model() {
            @Override
            public Object initial() {
                return new HashMap<String, Long>();
            }

            @Override
            @SuppressWarnings("unchecked")
            public Object step(Object state, Op op) {
                Map<String, Long> s = (Map<String, Long>) state;
                switch (op.type()) {
                    case INCR -> {
                        long next = s.getOrDefault(op.key(), 0L) + 1;
                        if (!Long.toString(next).equals(op.value())) {
                            return null; // 返回值非“恰好 +1” → 双增/丢增，拒绝
                        }
                        Map<String, Long> ns = new HashMap<>(s);
                        ns.put(op.key(), next);
                        return ns;
                    }
                    case READ -> {
                        String cur = s.containsKey(op.key()) ? Long.toString(s.get(op.key())) : null;
                        return Objects.equals(cur, op.value()) ? s : null;
                    }
                    default -> throw new IllegalArgumentException("counter model does not support " + op.type());
                }
            }
        };
    }

    private LinearizabilityChecker() {
    }

    /** 用默认寄存器模型检查（向后兼容）。 */
    public static Result check(List<Op> ops) {
        return check(ops, registerModel());
    }

    /** 用给定顺序模型 {@code model} 检查这段并发历史是否线性一致。 */
    public static Result check(List<Op> ops, Model model) {
        if (ops.isEmpty()) {
            return new Result(true);
        }

        // 事件双向链表（call在前、return在后；同刻call先于return），含head/tail哨兵。
        List<Event> events = new ArrayList<>();
        int n = 0;
        for (Op op : ops) {
            Event call = new Event(false, n, op);
            Event ret = new Event(true, n, op);
            call.match = ret;
            ret.match = call;
            events.add(call);
            events.add(ret);
            n++;
        }
        events.sort(
                (a, b) -> {
                    long ta = a.isReturn ? a.op.returnTime() : a.op.callTime();
                    long tb = b.isReturn ? b.op.returnTime() : b.op.callTime();
                    if (ta != tb) {
                        return Long.compare(ta, tb);
                    }
                    return Boolean.compare(a.isReturn, b.isReturn); // 同刻call先于return
                });
        Event head = new Event(false, -1, null);
        Event tail = new Event(true, -1, null); // 走到tail即触发回溯
        Event prev = head;
        for (Event e : events) {
            prev.next = e;
            e.prev = prev;
            prev = e;
        }
        prev.next = tail;
        tail.prev = prev;

        boolean[] linearized = new boolean[n];
        Set<CacheKey> cache = new HashSet<>();
        Deque<CallRecord> calls = new ArrayDeque<>();
        Object state = model.initial();

        Event entry = head.next;
        while (head.next != tail) {
            if (!entry.isReturn) {
                Object ns = model.step(state, entry.op);
                if (ns != null) {
                    linearized[entry.id] = true;
                    CacheKey key = new CacheKey(linearized.clone(), ns);
                    if (cache.add(key)) {
                        calls.push(new CallRecord(entry, state));
                        state = ns;
                        lift(entry);
                        entry = head.next;
                        continue;
                    }
                    linearized[entry.id] = false; // 该 (集合,状态) 已探索
                }
                entry = entry.next; // 此处不可线性化 → 试下一个事件
            } else {
                if (calls.isEmpty()) {
                    return new Result(false); // 当前前缀走不通且无可回溯 → 非线性一致
                }
                CallRecord cr = calls.pop();
                entry = cr.entry;
                state = cr.state;
                linearized[entry.id] = false;
                unlift(entry);
                entry = entry.next;
            }
        }
        return new Result(true);
    }

    // 链表上移除call+return；不修改被移除节点自身的prev/next，故unlift能还原（含相邻情形）。
    private static void lift(Event call) {
        call.prev.next = call.next;
        call.next.prev = call.prev;
        Event ret = call.match;
        ret.prev.next = ret.next;
        ret.next.prev = ret.prev;
    }

    private static void unlift(Event call) {
        Event ret = call.match;
        ret.prev.next = ret;
        ret.next.prev = ret;
        call.prev.next = call;
        call.next.prev = call;
    }

    // 历史事件双向链表节点：每个Op拆成一个call与一个return事件，二者共享id（=Op在输入中的下标），
    // 经match互指，用于lift/unlift时成对摘除/还原。
    private static final class Event {
        final boolean isReturn;
        final int id;
        final Op op;
        Event prev;
        Event next;
        Event match;

        Event(boolean isReturn, int id, Op op) {
            this.isReturn = isReturn;
            this.id = id;
            this.op = op;
        }
    }

    private record CallRecord(Event entry, Object state) {
    }

    private record CacheKey(boolean[] linearized, Object state) {
        @Override
        public boolean equals(Object o) {
            return o instanceof CacheKey c
                    && Arrays.equals(linearized, c.linearized)
                    && state.equals(c.state);
        }

        @Override
        public int hashCode() {
            return 31 * Arrays.hashCode(linearized) + state.hashCode();
        }
    }
}
