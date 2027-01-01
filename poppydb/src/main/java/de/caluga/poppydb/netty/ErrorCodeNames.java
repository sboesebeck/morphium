package de.caluga.poppydb.netty;

import java.util.Map;

/**
 * The codeName mongod sends for an error code, for the codes PoppyDB answers with. Names as in mongod's
 * error_codes.yml; a code without a name there is answered as "Location" followed by the number.
 */
final class ErrorCodeNames {

    private static final Map<Integer, String> NAMES = Map.ofEntries(
            Map.entry(1, "InternalError"),
            Map.entry(2, "BadValue"),
            Map.entry(8, "UnknownError"),
            Map.entry(9, "FailedToParse"),
            Map.entry(11, "UserNotFound"),
            Map.entry(13, "Unauthorized"),
            Map.entry(14, "TypeMismatch"),
            Map.entry(15, "Overflow"),
            Map.entry(17, "ProtocolError"),
            Map.entry(18, "AuthenticationFailed"),
            Map.entry(20, "IllegalOperation"),
            Map.entry(22, "InvalidBSON"),
            Map.entry(26, "NamespaceNotFound"),
            Map.entry(27, "IndexNotFound"),
            Map.entry(28, "PathNotViable"),
            Map.entry(31, "RoleNotFound"),
            Map.entry(40, "ConflictingUpdateOperators"),
            Map.entry(43, "CursorNotFound"),
            Map.entry(48, "NamespaceExists"),
            Map.entry(50, "MaxTimeMSExpired"),
            Map.entry(52, "DollarPrefixedFieldName"),
            Map.entry(56, "EmptyFieldName"),
            Map.entry(59, "CommandNotFound"),
            Map.entry(64, "WriteConcernTimeout"),
            Map.entry(66, "ImmutableField"),
            Map.entry(67, "CannotCreateIndex"),
            Map.entry(72, "InvalidOptions"),
            Map.entry(73, "InvalidNamespace"),
            Map.entry(76, "NoReplicationEnabled"),
            Map.entry(85, "IndexOptionsConflict"),
            Map.entry(86, "IndexKeySpecsConflict"),
            Map.entry(91, "ShutdownInProgress"),
            Map.entry(96, "OperationFailed"),
            Map.entry(100, "UnsatisfiableWriteConcern"),
            Map.entry(112, "WriteConflict"),
            Map.entry(115, "CommandNotSupported"),
            Map.entry(121, "DocumentValidationFailure"),
            Map.entry(136, "CappedPositionLost"),
            Map.entry(146, "ExceededMemoryLimit"),
            Map.entry(168, "InvalidPipelineOperator"),
            Map.entry(189, "PrimarySteppedDown"),
            Map.entry(197, "InvalidIndexSpecificationOption"),
            Map.entry(225, "TransactionTooOld"),
            Map.entry(251, "NoSuchTransaction"),
            Map.entry(256, "TransactionCommitted"),
            Map.entry(262, "ExceededTimeLimit"),
            Map.entry(263, "OperationNotSupportedInTransaction"),
            Map.entry(286, "ChangeStreamHistoryLost"),
            Map.entry(291, "NoQueryExecutionPlans"),
            Map.entry(10107, "NotWritablePrimary"),
            Map.entry(10334, "BSONObjectTooLarge"),
            Map.entry(11000, "DuplicateKey"),
            Map.entry(11600, "InterruptedAtShutdown"),
            Map.entry(11601, "Interrupted"),
            Map.entry(11602, "InterruptedDueToReplStateChange"),
            Map.entry(13113, "MergeStageNoMatchingDocument"),
            Map.entry(13435, "NotPrimaryNoSecondaryOk"),
            Map.entry(13436, "NotPrimaryOrSecondary"),
            Map.entry(40414, "IDLFailedToParse"),
            Map.entry(40415, "IDLUnknownField"));

    private ErrorCodeNames() {
    }

    static String of(int code) {
        String name = NAMES.get(code);
        return name != null ? name : "Location" + code;
    }
}
