package com.slg.common.storage.cache;

import com.slg.common.storage.model.EntityData;

import java.util.HashMap;
import java.util.Map;

/**
 * 单个 {@code ownerId} 在内存中的表容器（第一层字典的值）。
 * <p>同一个 {@code ownerId} 的读写、装载、卸载均在它所属的业务串行线程里执行，
 * 因此内部直接使用普通 {@link HashMap}，零并发开销；外部其他线程不得直接访问 {@link #tables}。
 */
final class OwnerSlot {

    /** 该 ownerId 当前已装载进内存的表：表类型 -> 单表数据条目。 */
    final Map<Class<? extends EntityData>, TableEntry> tables = new HashMap<>();
}
