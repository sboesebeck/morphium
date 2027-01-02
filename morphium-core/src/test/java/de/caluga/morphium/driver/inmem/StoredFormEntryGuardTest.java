package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.commands.MongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-127 (#336): every public method of the InMemoryDriver that takes documents is on one of two lists. It either NORMALISES (it sends what the caller supplies through
 * the BSON encoder and decoder before it runs, so that the driver stores and compares what a wire driver reads back from MongoDB), or its CALLER SUPPLIES THE ENCODED
 * FORM (the direct methods, which PoppyDB calls with values decoded from the wire and which therefore must not pay for a second round trip).
 *
 * <p>A new public method that takes a Map, a Collection or a MongoCommand fails this test until somebody decides which of the two it is and writes it down here. A method
 * that is listed and no longer exists fails it too, so the lists do not rot. The public {@code aggregate*} methods of the InMemAggregator are the typed aggregation and
 * are listed the same way. A few public methods take a List or Map that holds no documents; they are named in a third list, so that the test stays complete.
 *
 * <p>Not a method and therefore not on a list: the bulk context of {@code createBulkContext(...)} normalises each request in {@code execute()}
 * (StoredFormEntryPointsTest covers it).
 */
@Tag("core")
public class StoredFormEntryGuardTest {

    /** sends what the caller supplies through the encoder and the decoder */
    private static final Set<String> NORMALISES = Set.of(
        "InMemoryDriver.sendCommand(MongoCommand)",
        "InMemoryDriver.watch(WatchCommand)",
        "InMemAggregator.aggregate()",
        "InMemAggregator.aggregate(AsyncOperationCallback)",
        "InMemAggregator.aggregateIterable()",
        "InMemAggregator.aggregateMap()",
        "InMemAggregator.aggregateMap(AsyncOperationCallback)"
    );

    /** stores and compares what it is given: the caller supplies the encoded form */
    private static final Set<String> CALLER_SUPPLIES_ENCODED_FORM = Set.of(
        // the filter of the leading $match, which the aggregator encoded before; the documents are the stored ones
        "InMemoryDriver.aggregateOverStoredDocuments(String, String, Map, Map, UnaryOperator)",
        // change events of another node: their documents are stored there already
        "InMemoryDriver.applyReplicatedCommit(List)",
        // PoppyDB only: sizes the documents of a batch, stores and compares nothing
        "InMemoryDriver.byteCappedCount(List, int)",
        // index specifications of a createIndexes command: only looked at, nothing is stored
        "InMemoryDriver.checkIndexSpecifications(List)",
        "InMemoryDriver.count(String, String, Map, Collation, ReadPreference)",
        "InMemoryDriver.countWithCollation(String, String, Map, Map, ReadPreference)",
        "InMemoryDriver.createIndex(String, String, Map, Map)",
        "InMemoryDriver.createIndexes(String, String, List)",
        "InMemoryDriver.delete(String, String, Map, Map, boolean, Map, WriteConcern)",
        "InMemoryDriver.distinct(String, String, String, Map, Map)",
        "InMemoryDriver.find(String, String, Map, Map, Map, Map, int, int)",
        "InMemoryDriver.find(String, String, Map, Map, Map, int, int)",
        "InMemoryDriver.findAggregationInput(String, String, Map, Map)",
        "InMemoryDriver.findAggregationInput(String, String, Map, Map, boolean)",
        "InMemoryDriver.findAndOneAndDelete(String, String, Map, Map, Map)",
        "InMemoryDriver.findAndOneAndReplace(String, String, Map, Map, Map, Map)",
        "InMemoryDriver.findAndOneAndUpdate(String, String, Map, Map, Map, Map)",
        "InMemoryDriver.findAndOneAndUpdate(String, String, Map, Map, Map, Map, boolean, boolean)",
        "InMemoryDriver.findAndOneAndUpdate(String, String, Map, Map, Map, Map, boolean, boolean, List)",
        "InMemoryDriver.initIteration(String, String, Map, Map, Map, int, int, int, ReadPreference, Collation, Map)",
        "InMemoryDriver.insert(String, String, List, Map)",
        "InMemoryDriver.insert(String, String, List, Map, boolean)",
        "InMemoryDriver.mapReduce(String, String, String, String, Map)",
        "InMemoryDriver.mapReduce(String, String, String, String, Map, Map, Collation)",
        // PoppyDB only, with the find command read from the wire
        "InMemoryDriver.openServerTail(Map, TailListener)",
        // the public handlers: sendCommand reaches them after it normalised the command; whoever calls one directly (PoppyDB, with a command read from the wire) supplies
        // the encoded form
        "InMemoryDriver.runCommand(CreateRoleAdminCommand)",
        "InMemoryDriver.runCommand(CreateUserAdminCommand)",
        "InMemoryDriver.runCommand(ExplainCommand)",
        "InMemoryDriver.runCommand(FindCommand)",
        "InMemoryDriver.runCommand(GenericCommand)",
        "InMemoryDriver.runCommand(InsertMongoCommand)",
        "InMemoryDriver.runCommand(KillCursorsCommand)",
        "InMemoryDriver.runCommand(ListCollectionsCommand)",
        "InMemoryDriver.runCommand(ListDatabasesCommand)",
        "InMemoryDriver.runCommand(ListIndexesCommand)",
        "InMemoryDriver.runCommand(MapReduceCommand)",
        "InMemoryDriver.runCommand(RenameCollectionCommand)",
        "InMemoryDriver.runCommand(ReplicastStatusCommand)",
        "InMemoryDriver.runCommand(SaslAuthCommand)",
        "InMemoryDriver.runCommand(ShutdownCommand)",
        "InMemoryDriver.runCommand(StoreMongoCommand)",
        "InMemoryDriver.runCommand(WatchCommand)",
        "InMemoryDriver.runCommand(X509AuthCommand)",
        // replaces the data of a database with the given collections, as they are (the restore of a dump ends here)
        "InMemoryDriver.setDatabase(String, Map)",
        "InMemoryDriver.store(String, String, List, Map)",
        "InMemoryDriver.tailableIteration(String, String, Map, Map, Map, int, int, int, ReadPreference, int, DriverTailableIterationCallback)",
        "InMemoryDriver.update(String, String, Map, Map, Map, boolean, boolean, Map, Map)",
        "InMemoryDriver.update(String, String, Map, Map, Map, boolean, boolean, Map, Map, List)",
        "InMemoryDriver.update(String, String, Map, Map, Map, List, boolean, boolean, Map, Map, List)",
        "InMemoryDriver.update(String, String, Map, Map, Map, List, boolean, boolean, Map, Map, List, Map)",
        // the constants c and let of a pipeline update: bound as they are
        "InMemoryDriver.updateVariables(Map, Map)"
    );

    /** takes a List or Map that holds no documents of a caller: nothing to decide */
    private static final Set<String> NO_DOCUMENTS = Set.of(
        // the capped options and the validation rule of a collection
        "InMemoryDriver.applyCollectionOptions(String, String, Map)",
        // look at the shape of the statements and at the numbers skip and limit
        "InMemoryDriver.checkUpdateStatements(List)",
        "InMemoryDriver.countOf(long, Map)",
        "InMemoryDriver.insertedCountFromWriteErrors(int, boolean, List)",
        "InMemoryDriver.setHostSeed(List)"
    );

    private static boolean takesDocuments(Method m) {
        for (Class<?> p : m.getParameterTypes()) {
            if (Map.class.isAssignableFrom(p) || Collection.class.isAssignableFrom(p) || MongoCommand.class.isAssignableFrom(p)) {
                return true;
            }
        }

        return false;
    }

    private static String signature(Class<?> owner, Method m) {
        return owner.getSimpleName() + "." + m.getName() + "(" + java.util.Arrays.stream(m.getParameterTypes()).map(Class::getSimpleName).collect(Collectors.joining(", ")) + ")";
    }

    private static Set<String> entryMethods() {
        Set<String> found = new TreeSet<>();

        for (Method m : InMemoryDriver.class.getMethods()) {
            if (Modifier.isPublic(m.getModifiers()) && !m.isSynthetic() && !m.isBridge() && takesDocuments(m)) {
                found.add(signature(InMemoryDriver.class, m));
            }
        }

        for (Method m : InMemAggregator.class.getMethods()) {
            if (Modifier.isPublic(m.getModifiers()) && !m.isSynthetic() && !m.isBridge() && m.getName().startsWith("aggregate")) {
                found.add(signature(InMemAggregator.class, m));
            }
        }

        return found;
    }

    @Test
    public void everyPublicMethodThatTakesDocumentsIsOnOneOfTheTwoLists() {
        Set<String> found = entryMethods();
        List<String> undecided = new ArrayList<>();

        for (String signature : found) {
            if (!NORMALISES.contains(signature) && !CALLER_SUPPLIES_ENCODED_FORM.contains(signature) && !NO_DOCUMENTS.contains(signature)) {
                undecided.add(signature);
            }
        }

        assertTrue(undecided.isEmpty(), "public methods that take documents and are on neither list of StoredFormEntryGuardTest (decide: does the method send them through the "
                   + "encoder, or does its caller supply the encoded form?):\n        \"" + String.join("\",\n        \"", undecided) + "\"");
    }

    @Test
    public void noMethodIsOnBothListsAndEveryListedMethodExists() {
        Set<String> both = new TreeSet<>(NORMALISES);
        both.retainAll(CALLER_SUPPLIES_ENCODED_FORM);
        assertTrue(both.isEmpty(), "on both lists: " + both);
        Set<String> gone = new TreeSet<>(NORMALISES);
        gone.addAll(CALLER_SUPPLIES_ENCODED_FORM);
        gone.addAll(NO_DOCUMENTS);
        gone.removeAll(entryMethods());
        assertTrue(gone.isEmpty(), "listed in StoredFormEntryGuardTest, but no such public method exists any more: " + gone);
    }
}
