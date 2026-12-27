package de.caluga.morphium.driver.bulk;/**
 * Created by stephan on 13.11.15.
 */

import de.caluga.morphium.driver.Doc;

import java.util.List;
import java.util.Map;

/**
 * bulk request for updating
 **/
@SuppressWarnings("CommentedOutCode")
public class UpdateBulkRequest extends BulkRequest {
    private Doc query;
    private Doc cmd;

    //    public enum UpdateOperation {
    //        set, inc, pop, push, unset, rename, max, min, mul,
    //    }

    //    private UpdateOperation op;
    private boolean upsert = false;
    private boolean multiple = false;

    public boolean isMultiple() {
        return multiple;
    }

    public void setMultiple(boolean multiple) {
        this.multiple = multiple;
    }

    public boolean isUpsert() {
        return upsert;
    }

    public void setUpsert(boolean upsert) {
        this.upsert = upsert;
    }

    public Doc getQuery() {
        return query;
    }

    public void setQuery(Doc query) {
        this.query = query;
    }

    //    public void setOperation(UpdateOperation up) {
    //        this.op = up;
    //    }
    //
    //    public UpdateOperation getOperation() {
    //        return op;
    //    }

    private Map<String, Object> collation;
    private List<Map<String, Object>> arrayFilters;
    private Map<String, Object> sort;

    public Map<String, Object> getCollation() {
        return collation;
    }

    public void setCollation(Map<String, Object> collation) {
        this.collation = collation;
    }

    public List<Map<String, Object>> getArrayFilters() {
        return arrayFilters;
    }

    public void setArrayFilters(List<Map<String, Object>> arrayFilters) {
        this.arrayFilters = arrayFilters;
    }

    public Map<String, Object> getSort() {
        return sort;
    }

    public void setSort(Map<String, Object> sort) {
        this.sort = sort;
    }

    /** the update statement as the update command takes it; a key is only present if its value is set, see {@code UpdateMongoCommand.addUpdate} */
    public Doc toStatement() {
        Doc ret = Doc.of("q", query, "u", cmd, "upsert", upsert, "multi", multiple);

        if (arrayFilters != null) {
            ret.put("arrayFilters", arrayFilters);
        }

        if (collation != null) {
            ret.put("collation", collation);
        }

        if (sort != null && !sort.isEmpty()) {
            ret.put("sort", sort);
        }

        return ret;
    }

    public Doc getCmd() {
        return cmd;
    }

    public void setCmd(Doc cmd) {
        this.cmd = cmd;
    }
}
