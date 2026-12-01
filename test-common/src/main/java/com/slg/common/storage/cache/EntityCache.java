package com.slg.common.storage.cache;

import com.slg.common.storage.model.EntityData;
import com.slg.common.storage.model.EntityRegistry;
import com.slg.common.storage.model.KeyCodec;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 纯内存实体缓存容器（L1 热数据层），与 {@link com.slg.common.storage.dao.RedisEntityDao}、
 * {@link com.slg.common.storage.dao.MysqlEntityDao} 平级。
 * <p><b>职责边界：</b>
 * <ul>
 *     <li>只做纯内存的装载（{@link #load}）、查询（{@link #getOne} / {@link #get} / {@link #list}）、
 *     写入（{@link #put}）、删除（{@link #remove}）与卸载（{@link #evict} / {@link #evictOwner}）；</li>
 *     <li><b>零 IO、零线程池依赖</b>：不持有 {@code EntityRepository}、{@code WriteBuffer} 或任何 {@code Executor}，
 *     不主动回源查 Redis/MySQL；什么时候拉取、什么时候落盘、什么时候满足条件可以卸载，全部由上层编排；</li>
 *     <li><b>不记录活跃时间</b>：是否卸载由业务服按归属实体的在线/离线状态决定（例如离线超过一定时间且写缓冲已全部写出），
 *     本类只提供 {@link #loadedTypes}、{@link #evict}、{@link #evictOwner} 供上层调用；</li>
 *     <li>采用 {@code ownerId -> OwnerSlot -> (Class -> TableEntry)} 两层字典，单个 {@code ownerId} 的方法由调用方保证在
 *     同一业务串行线程调用，内层零锁开销。</li>
 * </ul>
 */
public final class EntityCache {

    /**
     * 仅用于校验已注册表类型与主键列数，纯内存无 IO。
     */
    private final EntityRegistry registry;

    /**
     * 外层字典：ownerId -> 该 owner 已装载的表集合。
     */
    private final ConcurrentHashMap<Long, OwnerSlot> owners = new ConcurrentHashMap<>();

    /**
     * 当前驻留在内存中的表总数（跨所有 ownerId），供监控 O(1) 读取。
     */
    private final AtomicInteger cachedTableCount = new AtomicInteger();

    public EntityCache(EntityRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    // ---------------------------------------------------------------- 装载（外部从存储拉好实体后塞入内存）

    /**
     * 将外部已拉取好的某张表实体集合装载进内存（即使 {@code entities} 为空，也标记该表已装载）。
     * 若该表已在内存中，用最新传入的数据整表覆盖；首次装载时递增 {@link #cachedTableCount}。
     */
    public <T extends EntityData> void load(long ownerId, Class<T> type, Collection<T> entities) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(entities, "entities");
        registry.meta(type);
        TableEntry entry = new TableEntry();
        for (T entity : entities) {
            checkOwnership(ownerId, type, entity);
            entry.rows.put(rowKey(entity), entity);
        }
        OwnerSlot slot = owners.computeIfAbsent(ownerId, k -> new OwnerSlot());
        if (slot.tables.put(type, entry) == null) {
            cachedTableCount.incrementAndGet();
        }
    }

    /**
     * 判断该 {@code ownerId} 的指定表是否已经装载在内存中。
     */
    public boolean isLoaded(long ownerId, Class<? extends EntityData> type) {
        OwnerSlot slot = owners.get(ownerId);
        return slot != null && slot.tables.containsKey(type);
    }

    // ---------------------------------------------------------------- 纯内存查询（未装载或不存在均返回 null / 空列表）

    /**
     * 查询 1:1 表（主键只有 ownerId）的单行实体；表未装载或该行不存在时返回 {@code null}。
     */
    public <T extends EntityData> T getOne(Class<T> type, long ownerId) {
        return get(type, ownerId);
    }

    /**
     * 按完整主键查询单行实体；表未装载或该行不存在时均返回 {@code null}。
     */
    public <T extends EntityData> T get(Class<T> type, Object... keys) {
        TableEntry entry = entry(KeyCodec.ownerOf(keys), type);
        if (entry == null) {
            return null;
        }
        return type.cast(entry.rows.get(rowKey(type, keys)));
    }

    /**
     * 查询该 {@code ownerId} 在指定表下当前内存中的全部实体副本；表未装载或无数据时返回空列表。
     */
    public <T extends EntityData> List<T> list(Class<T> type, long ownerId) {
        TableEntry entry = entry(ownerId, type);
        if (entry == null || entry.rows.isEmpty()) {
            return Collections.emptyList();
        }
        List<T> result = new ArrayList<>(entry.rows.size());
        for (EntityData entity : entry.rows.values()) {
            result.add(type.cast(entity));
        }
        return result;
    }

    // ---------------------------------------------------------------- 纯内存增改删

    /**
     * 新增或覆盖一行实体。要求该表已经装载，否则内存中只有部分行，会被误当作整表。
     *
     * @throws IllegalStateException 该 ownerId 的这张表尚未装载
     */
    public void put(EntityData entity) {
        Objects.requireNonNull(entity, "entity");
        TableEntry entry = entry(entity.ownerId(), entity.getClass());
        if (entry == null) {
            throw new IllegalStateException("table not loaded: owner=" + entity.ownerId()
                    + ", type=" + entity.getClass().getName());
        }
        entry.rows.put(rowKey(entity), entity);
    }

    /**
     * 从内存中移除指定实体对应的行。
     *
     * @return 原本存在并被移除返回 {@code true}，否则返回 {@code false}
     */
    public boolean remove(EntityData entity) {
        Objects.requireNonNull(entity, "entity");
        TableEntry entry = entry(entity.ownerId(), entity.getClass());
        return entry != null && entry.rows.remove(rowKey(entity)) != null;
    }

    /**
     * 按完整主键从内存中移除一行。
     *
     * @return 原本存在并被移除返回 {@code true}，否则返回 {@code false}
     */
    public boolean removeByKey(Class<? extends EntityData> type, Object... keys) {
        TableEntry entry = entry(KeyCodec.ownerOf(keys), type);
        return entry != null && entry.rows.remove(rowKey(type, keys)) != null;
    }

    // ---------------------------------------------------------------- 卸载（何时卸载由上层按在线/离线状态决定）

    /**
     * 查询该 {@code ownerId} 当前已装载在内存中的所有表类型集合（只读快照，供上层遍历检查卸载）。
     */
    public Set<Class<? extends EntityData>> loadedTypes(long ownerId) {
        OwnerSlot slot = owners.get(ownerId);
        if (slot == null) {
            return Collections.emptySet();
        }
        return Set.copyOf(slot.tables.keySet());
    }

    /**
     * 从内存中卸载指定的一张表；若卸载后该 {@code ownerId} 名下已无任何表，顺手从 {@link #owners} 移除该 {@code ownerId}。
     *
     * @return 实际卸载了该表返回 {@code true}；原本就不在内存中返回 {@code false}
     */
    public boolean evict(long ownerId, Class<? extends EntityData> type) {
        OwnerSlot slot = owners.get(ownerId);
        if (slot == null || slot.tables.remove(type) == null) {
            return false;
        }
        cachedTableCount.decrementAndGet();
        if (slot.tables.isEmpty()) {
            owners.remove(ownerId, slot);
        }
        return true;
    }

    /**
     * 一次性从内存中卸载该 {@code ownerId} 名下的全部表，并从 {@link #owners} 移除。
     *
     * @return 实际卸载的表数量
     */
    public int evictOwner(long ownerId) {
        OwnerSlot slot = owners.remove(ownerId);
        if (slot == null) {
            return 0;
        }
        int count = slot.tables.size();
        slot.tables.clear();
        cachedTableCount.addAndGet(-count);
        return count;
    }

    // ---------------------------------------------------------------- 监控视图

    /**
     * 当前在内存中有驻留数据的 {@code ownerId} 视图（外层 keySet，供上层按桶扫描）。
     */
    public Set<Long> ownerIds() {
        return Collections.unmodifiableSet(owners.keySet());
    }

    /**
     * 当前内存中有缓存表的 owner 数量。
     */
    public int cachedOwners() {
        return owners.size();
    }

    /**
     * 当前驻留在内存中的表总数。
     */
    public int cachedTables() {
        return cachedTableCount.get();
    }

    private TableEntry entry(long ownerId, Class<? extends EntityData> type) {
        OwnerSlot slot = owners.get(ownerId);
        return slot == null ? null : slot.tables.get(type);
    }

    private static void checkOwnership(long ownerId, Class<?> type, EntityData entity) {
        Objects.requireNonNull(entity, "entity");
        if (entity.getClass() != type) {
            throw new IllegalArgumentException("entity type mismatch: expected=" + type.getName()
                    + ", actual=" + entity.getClass().getName());
        }
        if (entity.ownerId() != ownerId) {
            throw new IllegalArgumentException("entity owner mismatch: expected=" + ownerId
                    + ", actual=" + entity.ownerId());
        }
    }

    private String rowKey(Class<? extends EntityData> type, Object... keys) {
        Object[] checked = registry.meta(type).checkKeys(keys);
        return KeyCodec.encode(checked);
    }

    /**
     * 从实体对象生成行 key（用于 load / put / remove）
     */
    private String rowKey(EntityData entity) {
        Object[] checked = registry.meta(entity.getClass()).checkKeys(entity.key());
        return KeyCodec.encode(checked);
    }
}
