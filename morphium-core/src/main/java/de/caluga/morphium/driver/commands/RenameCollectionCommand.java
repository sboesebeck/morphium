package de.caluga.morphium.driver.commands;

import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.Map;

public class RenameCollectionCommand extends AdminMongoCommand<RenameCollectionCommand> {
    private String to;
    /** Database of the target, null for the database of the source. Not a field of the wire command. */
    @Transient
    private String toDb;
    private Boolean dropTarget;

    public RenameCollectionCommand(MongoConnection d) {
        super(d);
    }

    /** The new collection name, without the database. */
    public String getTo() {
        return to;
    }

    public RenameCollectionCommand setTo(String to) {
        this.to = to;
        return this;
    }

    public String getToDb() {
        return toDb == null ? getDb() : toDb;
    }

    /** Moves the collection to another database; without it the collection stays in its database. */
    public RenameCollectionCommand setToDb(String toDb) {
        this.toDb = toDb;
        return this;
    }

    public Boolean getDropTarget() {
        return dropTarget;
    }

    public RenameCollectionCommand setDropTarget(Boolean dropTarget) {
        this.dropTarget = dropTarget;
        return this;
    }

    @Override
    public String getCommandName() {
        return "renameCollection";
    }

    @Override
    public Map<String, Object> asMap() {
        var m = super.asMap();
        m.put(getCommandName(), getDb() + "." + getColl());
        m.put("to", getToDb() + "." + to);
        return m;
    }

    @Override
    public RenameCollectionCommand fromMap(Map<String, Object> m) {
        super.fromMap(m);
        String[] source = splitNamespace(m.get(getCommandName()));
        String[] target = splitNamespace(m.get("to"));
        setDb(source[0]);
        setColl(source[1]);
        setToDb(target[0]);
        setTo(target[1]);
        return this;
    }

    /** {db, collection}, split at the first dot: collection names may contain dots. Empty parts if it is no namespace. */
    private static String[] splitNamespace(Object namespace) {
        String ns = namespace instanceof String s ? s : "";
        int dot = ns.indexOf('.');
        return dot < 0 ? new String[] {ns, ""} : new String[] {ns.substring(0, dot), ns.substring(dot + 1)};
    }
}
