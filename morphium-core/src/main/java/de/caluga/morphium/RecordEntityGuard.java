package de.caluga.morphium;

import de.caluga.morphium.annotations.AutoSequence;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.LastChange;
import de.caluga.morphium.annotations.Version;

import java.lang.reflect.Field;
import java.util.Collection;
import java.util.List;

/**
 * MOR-273: an {@code @Entity} record can be read, and written as long as nothing of it has to change. Every operation that would write a value back into the
 * record is refused here, before a sequence number is taken, a listener runs or anything is written. Without this the database is changed and the object is not.
 * Write support for records is GitHub #116.
 */
public final class RecordEntityGuard {
    private RecordEntityGuard() {
    }

    /** refuses an entity (or the first such element of a list) whose write would have to change the record */
    public static void checkWrite(Morphium morphium, Object entityOrList) {
        if (entityOrList instanceof Collection<?> lst) {
            for (Object o : lst) {
                checkEntity(morphium, o);
            }
        } else {
            checkEntity(morphium, entityOrList);
        }
    }

    /** refuses a change of single fields through the entity, which writes first and then sets the field of the object */
    public static void refuseChange(AnnotationAndReflectionHelper helper, Object entity) {
        Class<?> cls = recordEntityClass(helper, entity);

        if (cls != null) {
            throw refusal(cls, "a record cannot be changed in place; use the query based update");
        }
    }

    static void refuseReread(Morphium morphium, Object entity) {
        Class<?> cls = recordEntityClass(morphium.getARHelper(), entity);

        if (cls != null) {
            throw refusal(cls, "a record cannot be changed in place; read it again with findById");
        }
    }

    private static Class<?> recordEntityClass(AnnotationAndReflectionHelper helper, Object o) {
        if (o == null) {
            return null;
        }

        Class<?> cls = helper.getRealClass(o.getClass());
        return cls.isRecord() && helper.isAnnotationPresentInHierarchy(cls, Entity.class) ? cls : null;
    }

    private static IllegalArgumentException refusal(Class<?> cls, String reason) {
        return new IllegalArgumentException(cls.getName() + ": " + reason + " (records as entities are only partly supported, GitHub #116)");
    }

    private static void checkEntity(Morphium morphium, Object o) {
        AnnotationAndReflectionHelper helper = morphium.getARHelper();
        Class<?> cls = recordEntityClass(helper, o);

        if (cls == null) {
            return;
        }

        try {
            if (helper.getIdField(o).get(o) == null) {
                throw refusal(cls, "the id is null and cannot be assigned to a record; set it before writing");
            }

            if (!helper.getFields(cls, Version.class).isEmpty()) {
                throw refusal(cls, "the @Version field of a record cannot be written back");
            }

            if (!morphium.isAutoValuesEnabledForThread()) {
                return;
            }

            if (!helper.getFields(cls, LastChange.class).isEmpty()) {
                throw refusal(cls, "the @LastChange field of a record cannot be set");
            }

            for (String name : helper.getFields(cls, AutoSequence.class)) {
                if (morphium.isAutoSequenceUnset(helper.getField(cls, name), o)) {
                    throw refusal(cls, "an unset @AutoSequence field of a record cannot be assigned; set it before writing");
                }
            }

            if (copiesCreationTime(morphium, helper, cls)) {
                throw refusal(cls, "@CreationTime(checkForNew = true) copies the stored value into the object, which a record does not allow");
            }
        } catch (IllegalAccessException e) {
            throw new MorphiumException(e);
        }
    }

    /** as {@code Morphium.setAutoValues} decides it */
    private static boolean copiesCreationTime(Morphium morphium, AnnotationAndReflectionHelper helper, Class<?> cls) {
        List<String> fields = helper.getFields(cls, CreationTime.class);

        if (fields.isEmpty() || !morphium.getConfig().objectMappingSettings().isCheckForNew()) {
            return false;
        }

        CreationTime ct = helper.getAnnotationFromHierarchy(cls, CreationTime.class);

        if (ct == null) {
            Field field = helper.getField(cls, fields.get(0));
            ct = field.getAnnotation(CreationTime.class);
        }

        return ct != null && ct.checkForNew();
    }
}
