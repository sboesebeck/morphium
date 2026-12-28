package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class CommitTransactionCommand extends AdminMongoCommand<CommitTransactionCommand>{
    private boolean autocommit=false;
    private UUID lsid;
    private long txnNumber=0;

    public CommitTransactionCommand(MongoConnection d) {
        super(d);
    }

    /** {@code null}: the default of the server (MongoDB: majority) */
    private Map<String, Object> writeConcern;

    public Map<String, Object> getWriteConcern() {
        return writeConcern;
    }

    public CommitTransactionCommand setWriteConcern(Map<String, Object> writeConcern) {
        this.writeConcern = writeConcern;
        return this;
    }

    @Override
    public Map<String, Object> asMap() {
        var m=super.asMap();

        if (writeConcern != null) {
            m.put("writeConcern", writeConcern);
        }

        m.put("lsid", Doc.of("id",lsid));
        return m;
    }

    /** a commit answered {@code ok:1} with a {@code writeConcernError} has not succeeded: the new primary may not have the writes */
    @Override
    public Map<String, Object> execute() throws MorphiumDriverException {
        Map<String, Object> reply = super.execute();

        if (reply != null && reply.get("writeConcernError") instanceof Map<?, ?> error) {
            WriteConcernNotSatisfiedException e = new WriteConcernNotSatisfiedException("The transaction WAS COMMITTED on the primary but the "
                    + "write concern was not satisfied: " + error.get("errmsg") + " (code " + error.get("code") + ")");
            e.setMongoCode(error.get("code"));
            List<String> labels = new ArrayList<>();

            if (reply.get("errorLabels") instanceof List<?> fromServer) {
                fromServer.forEach(l -> labels.add(String.valueOf(l)));
            }

            if (!labels.contains("UnknownTransactionCommitResult")) {
                labels.add("UnknownTransactionCommitResult");
            }

            e.setErrorLabels(labels);
            e.setWriteResult(reply);
            throw e;
        }

        return reply;
    }

    @Override
    public String getCommandName() {
        return "commitTransaction";
    }

    public boolean isAutocommit() {
        return autocommit;
    }

    public CommitTransactionCommand setAutocommit(boolean autocommit) {
        this.autocommit = autocommit;
        return this;
    }

    public UUID getLsid() {
        return lsid;
    }

    public CommitTransactionCommand setLsid(UUID lsid) {
        this.lsid = lsid;
        return this;
    }

    public long getTxnNumber() {
        return txnNumber;
    }

    public CommitTransactionCommand setTxnNumber(long txnNumber) {
        this.txnNumber = txnNumber;
        return this;
    }
//Doc.of("commitTransaction", 1, "txnNumber", ctx.getTxnNumber(), "autocommit", false, "lsid", Doc.of("id", ctx.getLsid()), "$db", "admin")
}
