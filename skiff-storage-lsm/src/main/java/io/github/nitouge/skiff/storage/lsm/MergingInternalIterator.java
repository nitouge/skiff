package io.github.nitouge.skiff.storage.lsm;

import java.util.List;
import java.util.PriorityQueue;

/**
 * 把多个有序 {@link InternalIterator}（MemTable + 各SSTable）做 <b>k路归并</b>，按 {@link InternalKey#COMPARATOR}
 * 整体有序产出全部版本（同storageKey内seq高者先出）。用最小堆实现；只移动被弹出的那个源，其余源在堆中的key不变，故堆序稳定。
 */
final class MergingInternalIterator implements InternalIterator {

    private final PriorityQueue<InternalIterator> heap = new PriorityQueue<>(
            (x, y) -> InternalKey.compare(x.internalKey(), y.internalKey())
    );

    MergingInternalIterator(List<InternalIterator> sources) {
        for (InternalIterator s : sources) {
            // 只放有效源：堆里恒为定位在有效元素上的源，故peek()/valid()无需再判空。
            if (s.valid()) {
                heap.add(s);
            }
        }
    }

    @Override
    public boolean valid() {
        return !heap.isEmpty();
    }

    @Override
    public byte[] internalKey() {
        return current().internalKey();
    }

    @Override
    public byte[] value() {
        return current().value();
    }

    @Override
    public void next() {
        // 只前进堆顶这一个源；其余源的key不变，堆序保持稳定。前进后若耗尽则不再放回。
        InternalIterator top = current();
        heap.poll();
        top.next();
        if (top.valid()) {
            heap.offer(top);
        }
    }

    private InternalIterator current() {
        InternalIterator current = heap.peek();
        if (current == null) {
            throw new IllegalStateException("Iterator is invalid");
        }
        return current;
    }
}
