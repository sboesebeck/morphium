package de.caluga.morphium.cache;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Utils;
import de.caluga.morphium.query.Query;

import javax.cache.CacheManager;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * User: Stephan Bösebeck
 * Date: 07.03.13
 * Time: 09:57
 * <p>
 * Cache interface . you can set your own cache implementation to morphium if it implements this interface
 */
public interface MorphiumCache {
    /**
     * Suffix of the key of a result that {@link #addToCache(String, Class, List)} must not copy into the id cache: it was not read from
     * the default collection of the class, or the class has a name provider of its own, whose default collection can change. The id cache
     * is keyed by class and id only.
     */
    String NO_ID_CACHE_SUFFIX = " noidcache";

    <T> void addToCache(String k, Class<? extends T> type, List<T> ret);

    String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort, Map<String, Object> project, String collection, int skip, int limit);

    /**
     * Same key as the seven-argument method, with the collation of the query appended:
     * nothing for a null or empty collation, otherwise " collation:{key=value,...}" with sorted keys.
     * An implementation outside this repository keeps compiling because this method is a default;
     * it must still include the collation in its own {@link #getCacheKey(Query)}, which is the
     * method the query call sites use.
     */
    default String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort, Map<String, Object> project, String collection, int skip, int limit, Map<String, Object> collation) {
        return Utils.appendCollation(getCacheKey(type, qo, sort, project, collection, skip, limit), collation);
    }

    <T> List<T> getFromCache(Class<? extends T> type, String k);

    void clearCachefor(Class<?> cls);

    void resetCache();

    void close();

    void removeEntryFromIdCache(Class cls, Object id);

    void removeEntryFromCache(Class cls, Object id);

    <T> T getFromIDCache(Class<? extends T> type, Object id);

    Set<Class<?>> getCachedTypes();

    String getCacheKey(Query q);

    boolean isCached(Class<?> type, String k);

    void clearCacheIfNecessary(Class cls);

    void addCacheListener(CacheListener cl);

    void removeCacheListener(CacheListener cl);

    boolean isListenerRegistered(CacheListener cl);

    void setGlobalCacheTimeout(int tm);

    void setAnnotationAndReflectionHelper(AnnotationAndReflectionHelper hlp);

    void setHouskeepingIntervalPause(int p);

    /**
     * override the settings given in @Cache annotation with this value
     * this is useful to change cache behaviour during runtime
     *
     * @param type
     * @param time
     */
    void setValidCacheTime(Class type, int time);

    /**
     * reset cache time settings to default, if settings were cahnged using setValidCacheTime
     * @param type
     */
    void setDefaultCacheTime(Class type);

    Map<String, Integer> getSizes();

    void setCacheManager(CacheManager cacheManager);

    CacheManager getCacheManager();

}
