package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.query.MongoField;
import de.caluga.morphium.query.MongoFieldImpl;
import de.caluga.morphium.query.Query;

/**
 * The field of a condition for a path whose stored names are known already. {@code Query.f()} translates the names itself and cannot take such a path: behind a list, a map or an
 * {@code Object} field it would not see them again.
 */
final class StoredField {

    private StoredField() {
    }

    /** the field for {@code storedPath}, made the way the end of {@code Query.f()} makes it, so the value is converted as there */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static MongoField of(Query query, Morphium morphium, String storedPath) {
        MongoField field = new MongoFieldImpl<>();
        field.setFieldString(storedPath);
        field.setMapper(morphium.getMapper());
        field.setQuery(query);
        return field;
    }
}
