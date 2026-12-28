package de.caluga.morphium.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.cache.CacheManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Utils;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.cache.jcache.CacheEntry;
import de.caluga.morphium.query.Query;

/**
 * User: Stephan Bösebeck
 * Date: 07.03.13
 * Time: 10:56
 * <p>
 * The Cache implementation for morphium.
 */
public class MorphiumCacheImpl implements MorphiumCache {
    private final List<CacheListener> cacheListeners;
    private final Logger logger = LoggerFactory.getLogger(MorphiumCacheImpl.class);
    private final CacheHousekeeper cacheHousekeeper;
    private Map<Class<?>, Map<String, CacheEntry>> cache;
    private final Map<Class<?>, Map<Object, Object>> idCache;
    private AnnotationAndReflectionHelper annotationHelper = new AnnotationAndReflectionHelper(false); // only used to
    // get id's and
    // annotations,
    // camalcase
    // conversion
    // never happens

    public MorphiumCacheImpl() {
        cache = new ConcurrentHashMap<>();
        idCache = new ConcurrentHashMap<>();
        cacheListeners = new CopyOnWriteArrayList<>();
        cacheHousekeeper = new CacheHousekeeper(this);
        cacheHousekeeper.start();
    }

    @Override
    public void setGlobalCacheTimeout(int tm) {
        cacheHousekeeper.setGlobalValidCacheTime(tm);
    }

    @Override
    public void setHouskeepingIntervalPause(int p) {
        cacheHousekeeper.setHouskeepingPause(p);
    }

    @Override
    public void setAnnotationAndReflectionHelper(AnnotationAndReflectionHelper hlp) {
        annotationHelper = hlp;
        cacheHousekeeper.setAnnotationHelper(hlp);
    }

    @Override
    public void addCacheListener(CacheListener cl) {
        cacheListeners.add(cl);
    }

    @Override
    public boolean isListenerRegistered(CacheListener cl) {
        return cacheListeners.contains(cl);
    }

    @Override
    public void removeCacheListener(CacheListener cl) {
        cacheListeners.remove(cl);
    }

    /**
     * adds some list of objects to the cache manually...
     * is being used internally, and should be used with care
     *
     * @param k    - Key, usually the mongodb query string - should be created by
     *             createCacheKey
     * @param type - class type
     * @param ret  - list of results
     * @param <T>  - Type of record
     */
    @SuppressWarnings("unchecked")
    @Override
    public <T> void addToCache(String k, Class<? extends T> type, List<T> ret) {
        if (k == null) {
            return;
        }

        CacheEntry<T> co = new CacheEntry(ret, k);
        co.setKey(k);
        co.setType(type);

        for (CacheListener cl : cacheListeners) {
            co = cl.wouldAddToCache(k, co, getFromCache(type, k) != null);

            if (co == null) {
                return;
            }
        }

        if (!isIdList(k) && !k.contains("project:")) {
            // copy from idCache
            Map<Class<?>, Map<Object, Object>> idCacheClone = idCache; // getIdCache();

            boolean fillIdCache = !k.endsWith(NO_ID_CACHE_SUFFIX);

            for (T record : ret) {
                // registers the type for getCachedTypes(), also when its records stay out of the id cache
                Map<Object, Object> idMap = idCacheClone.computeIfAbsent(type, t -> new ConcurrentHashMap<>());

                if (!fillIdCache) {
                    break;
                }

                Object id = annotationHelper.getId(record);

                // e.g. read with a projection without _id
                if (id != null) {
                    idMap.put(id, record);
                }
            }

            // setIdCache(idCacheClone);
        }

        CacheEntry<T> e = new CacheEntry(ret, k);
        e.setLru(System.currentTimeMillis());
        // Map<Class<?>, Map<String, CacheEntry>> cl = (Map<Class<?>, Map<String,
        // CacheEntry>>) (((HashMap) cache).clone());
        cache.computeIfAbsent(type, t -> new ConcurrentHashMap<>()).put(k, e);
        // atomar execution of this operand - no synchronization needed
        // cache = cl;
    }

    /** whether this is the key of a cached {@code idList()}, whose result holds the ids themselves */
    static boolean isIdList(String key) {
        return key.endsWith("idlist");
    }

    @Override
    public void clearCacheIfNecessary(Class cls) {
        Cache c = annotationHelper.getAnnotationFromHierarchy(cls, Cache.class); // cls.getAnnotation(Cache.class);

        if (c != null) {
            if (c.clearOnWrite()) {
                clearCachefor(cls);
            }
        }
    }

    @SuppressWarnings("CommentedOutCode")
    @Override
    public boolean isCached(Class<?> type, String k) {
        if (type == null || k == null) {
            return false;
        }
        // Cache c = annotationHelper.getAnnotationFromHierarchy(type, Cache.class);
        // ///type.getAnnotation(Cache.class);
        // if (c != null) {
        // if (!c.readCache()) return false;
        // } else {
        // return false;
        // }
        Map<Class<?>, Map<String, CacheEntry>> snapshotCache = cache;
        Map<String, CacheEntry> typeCache = snapshotCache.get(type);
        if (typeCache == null) {
            return false;
        }
        CacheEntry entry = typeCache.get(k);
        return entry != null && entry.getResult() != null;
    }

    /**
     * return object by from cache. Cache key usually is the string-representation
     * of the search
     * query.toQueryObject()
     *
     * @param type - type
     * @param k    - cache key
     * @param <T>  - type param
     * @return resulting list
     */
    @Override
    @SuppressWarnings("unchecked")
    public <T> List<T> getFromCache(Class<? extends T> type, String k) {
        if (type == null || k == null) {
            return null;
        }
        Map<Class<?>, Map<String, CacheEntry>> snapshotCache = cache;
        Map<String, CacheEntry> typeCache = snapshotCache.get(type);
        if (typeCache == null) {
            return null;
        }
        final CacheEntry entry = typeCache.get(k);
        if (entry == null) {
            return null;
        }
        entry.setLru(System.currentTimeMillis());
        return (List<T>) entry.getResult();
    }

    @SuppressWarnings("unchecked")
    public Map<Class<?>, Map<String, CacheEntry>> getCache() {
        return cache; // (Map<Class<?>, Map<String, CacheEntry>>) (((ConcurrentHashMap)
        // cache).clone());
    }

    public void setCache(Map<Class<?>, Map<String, CacheEntry>> cache) {
        this.cache = cache;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> T getFromIDCache(Class<? extends T> type, Object id) {
        if (type == null || id == null) {
            return null;
        }
        Map<Object, Object> typeCache = idCache.get(type);
        if (typeCache == null) {
            return null;
        }
        return (T) typeCache.get(id);
    }

    @Override
    public void setValidCacheTime(Class type, int time) {
        cacheHousekeeper.setValidCacheTime(type, time);
    }

    @Override
    public void setDefaultCacheTime(Class type) {
        cacheHousekeeper.setDefaultValidCacheTime(type);
    }

    @SuppressWarnings("StringBufferMayBeStringBuilder")
    @Override
    public String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort,
        Map<String, Object> projection, String collection, int skip, int limit) {
        return Utils.getCacheKey(type, qo, sort, projection, collection, skip, limit, annotationHelper);
    }

    /**
     * create unique cache key for queries, also honoring skip &amp; limit and sorting
     *
     * @param q the query
     * @return the resulting cache key
     */
    @SuppressWarnings("unchecked")
    @Override
    public String getCacheKey(Query q) {
        return getCacheKey(q.getType(), q.toQueryObject(), q.getSort(), q.getFieldListForQuery(), q.getCollectionName(),
                q.getSkip(), q.getLimit(), q.getCollation() == null ? null : q.getCollation().toQueryObject());
    }

    @Override
    public void clearCachefor(Class<?> cls) {
        for (CacheListener cl : cacheListeners) {
            if (!cl.wouldClearCache(cls)) {
                logger.info("Not clearing cache due to veto of cache listener " + cl.getClass().getName());
                return;
            }
        }

        Map<String, CacheEntry> typeCache = cache.get(cls);
        if (typeCache != null) {
            typeCache.clear();
        }

        Map<Object, Object> typeIdCache = idCache.get(cls);
        if (typeIdCache != null) {
            typeIdCache.clear();
        }

        // clearCacheFor(cls);
    }

    @Override
    public Set<Class<?>> getCachedTypes() {
        return idCache.keySet();
    }

    @Override
    public void resetCache() {
        setCache(new ConcurrentHashMap<>());
    }

    @Override
    public void close() {
        cacheHousekeeper.end();
        resetCache();
    }

    @Override
    public void removeEntryFromIdCache(Class cls, Object id) {
        Map<Object, Object> typeIdCache = idCache.get(cls);
        if (typeIdCache != null) {
            typeIdCache.remove(id);
        }
    }

    @SuppressWarnings({ "unchecked", "CommentedOutCode" })
    @Override
    public void removeEntryFromCache(Class cls, Object id) {
        // Map<Class<?>, Map<String, CacheEntry>> c = getCache();
        // Map<Class<?>, Map<Object, Object>> idc = getIdCache();
        Map<Object, Object> typeIdCache = idCache.get(cls);
        if (typeIdCache != null) {
            Object cachedObject = typeIdCache.get(id);
            if (cachedObject != null) {
                for (CacheListener cl : cacheListeners) {
                    CacheEntry e = new CacheEntry(cachedObject, id);

                    if (!cl.wouldRemoveEntryFromCache(id, e, false)) {
                        logger.info("Not removing from cache due to veto from CacheListener " + cl.getClass().getName());
                        return;
                    }
                }
            }
            typeIdCache.remove(id);
        }
        Map<String, CacheEntry> typeCache = cache.get(cls);
        if (typeCache == null) {
            return;
        }
        ArrayList<String> toRemove = new ArrayList<>();

        for (String key : typeCache.keySet()) {
            CacheEntry cached = typeCache.get(key);
            if (cached != null) {
                for (Object el : (List) cached.getResult()) {
                    Object lid = isIdList(key) ? el : annotationHelper.getId(el);

                    if (lid == null) {
                        logger.error("Null id in CACHE?");
                        toRemove.add(key);
                    }

                    if (lid != null && lid.equals(id)) {
                        toRemove.add(key);
                    }
                }
            } else {
                logger.error("Null element in CACHE?");
            }
        }

        for (String k : toRemove) {
            typeCache.remove(k);
        }

        // setCache(c);
        // setIdCache(idc);
    }

    @Override
    public Map<String, Integer> getSizes() {
        Map<String, Integer> ret = new HashMap<>();

        for (Class type : cache.keySet()) {
            idCache.putIfAbsent(type, new ConcurrentHashMap<>());
            cache.putIfAbsent(type, new ConcurrentHashMap<>());
            ret.put("resultCache|" + type.getName(), cache.get(type).size());
            ret.put("idCache|" + type.getName(), idCache.get(type).size());
        }

        return ret;
    }

    @Override
    public void setCacheManager(CacheManager cacheManager) {
    }

    @Override
    public CacheManager getCacheManager() {
        return null;
    }
}
