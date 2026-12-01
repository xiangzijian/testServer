package com.slg.common.storage.cache;

import com.slg.common.storage.model.EntityData;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 单个 {@code ownerId} 在某一张表下的纯内存数据条目，挂在 {@link OwnerSlot#tables} 中。
 * <p>一旦本对象存在于 {@link OwnerSlot#tables}，即代表这张表已经完成装载（即使库里查出来是 0 行，{@link #rows} 为空 Map）。
 * 只在对应 {@code ownerId} 的业务串行线程中读写。
 */
final class TableEntry {

    /**
     * 本表在内存中的所有实体行，key 使用 {@link com.slg.common.storage.model.KeyCodec#encode(Object[])} 编码主键，
     * 避免调用方传入 int 或 long 主键时因包装类型不同而查不到。1:1 表最多 1 行，1:N 表多行。
     */
    final Map<String, EntityData> rows = new LinkedHashMap<>();
}
