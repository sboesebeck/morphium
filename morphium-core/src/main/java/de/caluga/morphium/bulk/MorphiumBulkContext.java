package de.caluga.morphium.bulk;/**
 * Created by stephan on 18.11.15.
 */

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageListener;
import de.caluga.morphium.Utils;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.bulk.DeleteBulkRequest;
import de.caluga.morphium.driver.bulk.UpdateBulkRequest;
import de.caluga.morphium.query.StoredForms;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.UpdateFieldGuards;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * context for doing bulk operations. What it does is, it stores all operations here and will send them to mongodb en block
 *
 * @param <T> - the type handled by this bulk context
 **/
@SuppressWarnings("unchecked")
public class MorphiumBulkContext<T> {
    private final Logger log = LoggerFactory.getLogger(MorphiumBulkContext.class);
    private final BulkRequestContext ctx;
    private final String database;

    private final List<Runnable> preEvents = new ArrayList<>();
    private final List<Runnable> postEvents = new ArrayList<>();

    /** for a context of the configured database */
    public MorphiumBulkContext(BulkRequestContext ctx) {
        this(ctx, ctx.getMorphium().getConfig().connectionSettings().getDatabase());
    }

    /** @param database the database the context was created for */
    public MorphiumBulkContext(BulkRequestContext ctx, String database) {
        this.ctx = ctx;
        this.database = database;
    }

    /** the context writes into one database, a query for another one must not end up there */
    private void requireDatabase(Query<?> query) {
        if (!query.getDB().equals(database)) {
            throw new IllegalArgumentException("The query is for the database " + query.getDB() + ", the bulk context writes to " + database);
        }
    }


    private void collationAndArrayFilters(UpdateBulkRequest up, Query<?> query) {
        if (query.getCollation() != null) {
            up.setCollation(query.getCollation().toQueryObject());
        }

        up.setArrayFilters(query.getArrayFilters());
    }

    public Map<String, Object> runBulk() {
        firePre();

        try {
            return ctx.execute();
        } finally {
            // MOR-059: also for a rejected bulk - requests were applied and the other nodes have to learn about it (caches)
            firePost();
        }
    }

    public int getNumberOfRequests() {
        return preEvents.size();
    }

    private void firePre() {
        preEvents.forEach(Runnable::run);
    }

    private void firePost() {
        postEvents.forEach(Runnable::run);
    }

    /**
     * MOR-047: the value of an update request in the shape the other update paths write (the update-value walk of the mapper): a whole field for {@code $set}, {@code $min} and
     * {@code $max}, a container element for {@code $push}. The numbers of {@code $inc} and {@code $mul}, the flags of {@code $currentDate} and {@code $unset}, the operand of
     * {@code $pop} and the new name of {@code $rename} are not marshalled (the new name is translated, see {@code createUpdateRequest}).
     */
    private Object marshalled(String command, Object value, java.lang.reflect.Field field) {
        switch (command) {
            case "$set":
            case "$setOnInsert":
            case "$min":
            case "$max":
                return ctx.getMorphium().getMapper().marshallUpdateValue(value, field);

            case "$push":
            case "$addToSet":
                return ctx.getMorphium().getMapper().marshallUpdateElement(value, field);

            default:
                return value;
        }
    }

    /** GH-593: the values as the caller gave them, before anything is added to the bulk */
    private void guardEncrypted(Query<T> query, String command, Map<String, Object> values, boolean upsert) {
        var helper = ctx.getMorphium().getARHelper();

        if (upsert) {
            UpdateFieldGuards.rejectEncryptedUpsertFilter(helper, query.getType(), query.toQueryObject());
        }

        if (command.equals("$unset") || command.equals("$pop")) {
            return;
        }

        for (Map.Entry<String, Object> e : values.entrySet()) {
            if (command.equals("$rename")) {
                UpdateFieldGuards.rejectEncryptedRename(helper, query.getType(), e.getKey(), String.valueOf(e.getValue()));
            } else {
                UpdateFieldGuards.rejectEncrypted(helper, query.getType(), e.getKey(), command, e.getValue());
            }
        }
    }

    /**
     * The stored name of a field for an update, as {@code Query.set()} resolves it (see {@code MorphiumWriterImpl}): a dotted path segment by segment, a single name
     * including its {@code @Aliases}. Unconditional, {@code translateUpdateFieldNames} is for {@code findOneAndUpdate} only.
     */
    private String storedName(Class<?> cls, String field) {
        var helper = ctx.getMorphium().getARHelper();
        return field.indexOf('.') >= 0 ? helper.resolveFieldPath(cls, field) : helper.getMongoFieldName(cls, field, true);
    }

    private void createUpdateRequest(Query<T> query, String command, Map<String,Object> valuesToSet, boolean upsert, boolean multiple) {
        requireDatabase(query);
        guardEncrypted(query, command, valuesToSet, upsert);
        @SuppressWarnings("unchecked") Map<String, Object> values = new LinkedHashMap();
        for (Map.Entry<String,Object> e:valuesToSet.entrySet()){
            Object value = marshalled(command, e.getValue(), UpdateFieldGuards.enumFieldAt(ctx.getMorphium().getARHelper(), query.getType(), e.getKey()));

            if (command.equals("$rename") && value instanceof String target) {
                // the new name is a field name too; no aliases: renaming back to an old name has to stay possible (as in UpdateBuilder.rename)
                value = ctx.getMorphium().getARHelper().resolveFieldPath(query.getType(), target);
            }

            values.put(storedName(query.getType(), e.getKey()), value);
        }
        UpdateBulkRequest up = ctx.addUpdateBulkRequest();
        up.setQuery(Doc.of(query.toQueryObject()));
        up.setUpsert(upsert);
        up.setCmd(Doc.of(upsert ? StoredForms.seedUpsert(up.getQuery(), UtilsMap.of(command, values)) : UtilsMap.of(command, values)));
        up.setMultiple(multiple);
        collationAndArrayFilters(up, query);
        preEvents.add(() -> {
            switch (command) {
                case "$set":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.SET);
                    break;
                case "$inc":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.INC);
                    break;
                case "$unset":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.UNSET);
                    break;
                case "$min":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.MIN);
                    break;
                case "$max":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.MAX);
                    break;
                case "$currentDate":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.CURRENTDATE);
                    break;

                case "$pop":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.POP);
                    break;

                case "$push":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.PUSH);
                    break;

                case "$mul":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.MUL);
                    break;

                case "$rename":
                    ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.RENAME);
                    break;
                default:
                    log.error("Unknown update command " + command);
            }
        });

        postEvents.add(() -> {
            switch (command) {
                case "$set":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.SET);
                    break;
                case "$inc":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.INC);
                    break;
                case "$unset":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.UNSET);
                    break;
                case "$min":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.MIN);
                    break;
                case "$max":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.MAX);
                    break;
                case "$currentDate":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.CURRENTDATE);
                    break;

                case "$pop":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.POP);
                    break;

                case "$push":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.PUSH);
                    break;

                case "$mul":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.MUL);
                    break;

                case "$rename":
                    ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.RENAME);
                    break;
                default:
                    log.error("Unknown update command " + command);
            }
        });
    }

    public void addInsertRequest(List<T> toInsert) {
        Map<Object, Boolean> isNew = new HashMap<>();
        List<Map<String, Object>> ins = new ArrayList<>();
        for (Object o : toInsert) {
            Map<String, Object> marshall = ctx.getMorphium().getMapper().serialize(o);
            ins.add(Doc.of(marshall));
            isNew.put(o, marshall.get("_id") == null);
        }

        ctx.addInsertBulkRequest(ins);
        preEvents.add(() -> {
            if (toInsert.size() == 1) {
                ctx.getMorphium().firePreStore(toInsert.get(0), ctx.getMorphium().getARHelper().getId(toInsert.get(0)) == null);
            } else {
                ctx.getMorphium().firePreStore(isNew);
            }
        });

        postEvents.add(() -> {
            if (toInsert.size() == 1) {
                ctx.getMorphium().firePostStore(toInsert.get(0), ctx.getMorphium().getARHelper().getId(toInsert.get(0)) == null);
            } else {
                ctx.getMorphium().firePostStore(isNew);
            }
        });


    }


    public void addDeleteRequest(T entity) {
        DeleteBulkRequest del = ctx.addDeleteBulkRequest();
        del.setQuery(Doc.of("_id", ctx.getMorphium().getARHelper().getId(entity)));
        del.setMultiple(false);
        preEvents.add(() -> ctx.getMorphium().firePreRemove(entity));

        postEvents.add(() -> ctx.getMorphium().firePostRemoveEvent(entity));

    }

    public void addDeleteRequest(List<T> entities) {
        entities.forEach(this::addDeleteRequest);

    }

    public void addDeleteRequest(Query<T> q, boolean multiple) {
        requireDatabase(q);
        DeleteBulkRequest del = ctx.addDeleteBulkRequest();
        del.setMultiple(multiple);
        del.setQuery(Doc.of(q.toQueryObject()));

        if (q.getCollation() != null) {
            del.setCollation(q.getCollation().toQueryObject());
        }

        preEvents.add(() -> ctx.getMorphium().firePreRemoveEvent(q));

        postEvents.add(() -> ctx.getMorphium().firePostRemoveEvent(q));
    }


    public void addCustomUpdateRequest(Query<T> query, Map<String, Object> command, boolean upsert, boolean multiple) {
        requireDatabase(query);
        if (upsert) {
            UpdateFieldGuards.rejectEncryptedUpsertFilter(ctx.getMorphium().getARHelper(), query.getType(), query.toQueryObject());
        }

        UpdateFieldGuards.rejectEncryptedRawUpdate(ctx.getMorphium().getARHelper(), query.getType(), command);
        UpdateBulkRequest up = ctx.addUpdateBulkRequest();
        up.setQuery(Doc.of(query.toQueryObject()));
        up.setUpsert(upsert);
        up.setMultiple(multiple);
        up.setCmd(Doc.of(upsert ? StoredForms.seedUpsert(up.getQuery(), command) : command));
        collationAndArrayFilters(up, query);
        preEvents.add(() -> ctx.getMorphium().firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.CUSTOM));

        postEvents.add(() -> ctx.getMorphium().firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.CUSTOM));
    }

    @SuppressWarnings("unused")
    public void addSetRequest(T obj, String field, Object value, boolean upsert) {
        //noinspection unchecked
        addSetRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, value, upsert, false);
    }

    @SuppressWarnings("unused")
    public void addUnSetRequest(T obj, String field, Object value, boolean upsert) {
        //noinspection unchecked
        Morphium m = ctx.getMorphium();
        @SuppressWarnings("unchecked") Query<T> q = m.createQueryFor((Class<T>) obj.getClass());
        q.f(ctx.getMorphium().getARHelper().getIdFieldName(obj))
                .eq(ctx.getMorphium().getARHelper().getId(obj));
        addUnsetRequest(q, field, value, upsert, false);
    }

    public void addSetRequest(Query<T> query, String field, Object value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$set", UtilsMap.of(field, value), upsert, multiple);
    }

    public void addUnsetRequest(Query<T> query, String field, Object value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$unset", UtilsMap.of(field, value), upsert, multiple);
    }

    public void addIncRequest(Query<T> query, String field, Number value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$inc", UtilsMap.of(field, value), upsert, multiple);
    }

    @SuppressWarnings("unused")
    public void addIncRequest(T obj, String field, Number value, boolean upsert) {
        //noinspection unchecked
        addIncRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, value, upsert, false);
    }

    public void addCurrentDateRequest(Query<T> query, boolean upsert, boolean multiple, String... fld) {
        Map<String, Object> toSet = new HashMap<>();
        for (String f : fld) {
            toSet.put(f, true);
        }
        createUpdateRequest(query, "$currentDate", toSet, upsert, multiple);
    }

    public void addCurrentDateRequest(T obj, String field, boolean upsert) {
        //noinspection unchecked
        addCurrentDateRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), upsert, false, field);
    }

    public void addMinRequest(Query<T> query, String field, Object value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$min", UtilsMap.of(field, value), upsert, multiple);
    }

    public void addMinRequest(Query<T> query, Map<String, Object> toSet, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$min", toSet, upsert, multiple);
    }

    public void addMinRequest(T obj, String field, Object value, boolean upsert) {
        //noinspection unchecked
        addMinRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, value, upsert, false);
    }

    public void addMaxRequest(Query<T> query, String field, Object value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$max", UtilsMap.of(field, value), upsert, multiple);
    }

    public void addMaxRequest(Query<T> query, Map<String, Object> toSet, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$max", toSet, upsert, multiple);
    }

    public void addMaxRequest(T obj, String field, Object value, boolean upsert) {
        //noinspection unchecked
        addMaxRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, value, upsert, false);
    }

    public void addRenameRequest(Query<T> query, String field, String newName, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$rename", UtilsMap.of(field, newName), upsert, multiple);
    }

    public void addRenameRequest(T obj, String field, String newName, boolean upsert) {
        //noinspection unchecked
        addRenameRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, newName, upsert, false);
    }

    public void addMulRequest(Query<T> query, String field, Number value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$mul", UtilsMap.of(field, value), upsert, multiple);
    }

    public void addMulRequest(T obj, String field, Number value, boolean upsert) {
        //noinspection unchecked
        addMulRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, value, upsert, false);
    }

    public void addPopRequest(Query<T> query, String field, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$pop", UtilsMap.of(field, 1), upsert, multiple);
    }

    public void addPopRequest(T obj, String field, boolean upsert) {
        //noinspection unchecked
        addPopRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, upsert, false);
    }

    public void addPushRequest(Query<T> query, String field, Object value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$push", UtilsMap.of(field, value), upsert, multiple);
    }

    public void addPushRequest(T obj, String field, Object value, boolean upsert) {
        //noinspection unchecked
        addPushRequest(ctx.getMorphium().createQueryFor((Class<T>) obj.getClass()).f(ctx.getMorphium().getARHelper().getIdFieldName(obj)).eq(ctx.getMorphium().getARHelper().getId(obj)), field, value, upsert, false);
    }


    public void addSetRequest(Query<T> query, Map<String, Object> toSet, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$set", toSet, upsert, multiple);
    }

    @SuppressWarnings("unused")
    public void addUnsetRequest(Query<T> query, Map<String, Object> toSet, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$unset", toSet, upsert, multiple);
    }

    @SuppressWarnings("unused")
    public void addIncRequest(Query<T> query, Map<String, Number> toInc, boolean upsert, boolean multiple) {
        Map<String,Object> m=new LinkedHashMap<>();
        for (Map.Entry<String,Number> e: toInc.entrySet()){
            m.put(e.getKey(),e.getValue());
        }
        createUpdateRequest(query, "$inc",m, upsert, multiple);
    }

    @SuppressWarnings("unused")
    public void addPushRequest(Query<T> query, String field, List<Object> value, boolean upsert, boolean multiple) {
        createUpdateRequest(query, "$push", UtilsMap.of(field, value), upsert, multiple);
    }


}
