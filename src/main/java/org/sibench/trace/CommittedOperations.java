package org.sibench.trace;

import static org.sibench.trace.IndexOperationTrace.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.sibench.trace.IndexOperationTrace.Operation;

/** Validates source outcomes, exporting committed writes and certified snapshot reads. */
final class CommittedOperations {
    static final int MAX_TRANSACTION_OPERATIONS = 1_000_000;
    private final Consumer output;

    @FunctionalInterface
    interface TransactionConsumer {
        /**
         * The list is valid only for the duration of this call and must not be retained or changed.
         */
        void accept(long version, java.util.List<Operation> operations) throws IOException;
    }

    private final TransactionConsumer transactions;
    private final ArrayList<Operation> pending = new ArrayList<>();

    private record Entry(int table, int index, IndexKey indexedValue, IndexKey primaryKey) {
        Entry(Operation operation) {
            this(operation.table(), operation.index(), operation.indexedValue(), operation.key());
        }
    }

    private record LastWrite(Operation operation, int slot) {}

    private final Map<Entry, LastWrite> lastWrites = new HashMap<>();
    private long transaction,
            lastVersion,
            lastCommittedVersion,
            ordinal,
            lastSource,
            sourceOperations,
            superseded;
    private Operation mutation, previousExpansion, searchGroup;
    private int expansionMembers, searchMembers;
    private long abortedTransactions, abortedWrites, coalescedWrites, peakBuffered;
    private boolean knownAbort;
    private long retainedAbortReads;
    private long localSearches, pendingContextEntries;

    CommittedOperations(Consumer output, TransactionConsumer transactions) {
        this.output = output;
        this.transactions = transactions;
    }

    void expectAbort() throws IOException {
        if (transaction != 0 || knownAbort)
            throw new IOException("Source outcome must precede its transaction");
        knownAbort = true;
    }

    void accept(Operation operation) throws IOException {
        validate(operation);
        if (!operation.localWrites().isEmpty()
                && (operation.flags() & TRANSACTION_LOCAL_SEARCH) != 0)
            throw new IOException("Source read has conflicting private visibility");
        if (knownAbort && transaction == 0 && operation.kind() != TRANSACTION_BEGIN)
            throw new IOException("Captured Abort requires a source transaction begin");
        if (operation.kind() == INSERT && operation.version() != 0)
            throw new IOException("Baseline requires timestamp zero");
        if (isControl(operation)) {
            control(operation);
            return;
        }
        if (transaction != 0) {
            if (operation.sourceEvent() < lastSource)
                throw new IOException("Source operation order moved backwards");
            lastSource = operation.sourceEvent();
        }
        if (searchGroup != null && !operation.grouped())
            throw new IOException("Interrupted source search group");
        if (operation.kind() == SEARCH) {
            search(operation);
            if ((operation.flags() & TRANSACTION_LOCAL_SEARCH) != 0) {
                localSearches++;
                operation = snapshot(operation).withLocalWrites(privateWrites(operation));
            } else if (operation.transactionId() != 0 && operation.mutationOrdinal() > 0)
                localSearches++;
        } else if (isMutation(operation)) mutation(operation);
        else if (transaction != 0
                || operation.transactionId() != 0
                || operation.mutationOrdinal() != 0)
            throw new IOException("Unexpected source transaction metadata");
        // Removed Abort slots contain no state; use the equivalent preceding committed read bound.
        if (operation.kind() == SEARCH
                && (operation.flags() & TRANSACTION_LOCAL_SEARCH) == 0
                && operation.readTimestamp() > lastCommittedVersion)
            operation =
                    IndexOperationTrace.search(
                                    operation.sourceEvent(),
                                    operation.table(),
                                    operation.index(),
                                    operation.range(),
                                    operation.key(),
                                    lastCommittedVersion,
                                    operation.expectedCount(),
                                    operation.flags(),
                                    operation.expansionPosition(),
                                    operation.expansionSize())
                            .withTransaction(operation.transactionId(), operation.mutationOrdinal())
                            .withWorkUnitId(operation.workUnitId())
                            .withLocalWrites(operation.localWrites());
        if (isMutation(operation)) {
            var previous =
                    lastWrites.put(
                            new Entry(operation),
                            new LastWrite(operation, knownAbort ? -1 : pending.size()));
            if (lastWrites.size() > MAX_TRANSACTION_OPERATIONS)
                throw new IOException("Private write context exceeds operation limit");
            if (previous != null && !knownAbort) {
                pending.set(previous.slot(), null);
                superseded++;
            }
        }
        if (transaction == 0) output.accept(operation);
        // PG already holds the complete native transaction; validate its aborted operations without
        // retaining them again.
        else if (knownAbort) {
            if (operation.kind() == SEARCH) retainAbortRead(operation);
            else abortedWrites++;
        }
        // Operations held for the outcome count against the limit, even when dropped or superseded
        // early.
        else if (sourceOperations++ >= MAX_TRANSACTION_OPERATIONS)
            throw new IOException("Source transaction exceeds operation buffer limit");
        else {
            pendingContextEntries += operation.localWrites().size();
            if (pendingContextEntries > MAX_TRANSACTION_OPERATIONS)
                throw new IOException("Buffered private read contexts exceed operation limit");
            pending.add(operation);
            peakBuffered = Math.max(peakBuffered, pending.size());
        }
    }

    private void control(Operation operation) throws IOException {
        if (operation.transactionId() <= 0
                || operation.transactionId() != operation.version()
                || operation.mutationOrdinal() != 0)
            throw new IOException("Invalid source transaction control");
        if (operation.kind() == TRANSACTION_BEGIN) {
            if (transaction != 0
                    || searchGroup != null
                    || operation.version() <= lastVersion
                    || operation.expectedCount() != 0)
                throw new IOException("Invalid source group begin/order");
            transaction = operation.transactionId();
            ordinal = lastSource = sourceOperations = superseded = pendingContextEntries = 0;
            mutation = previousExpansion = null;
            expansionMembers = 0;
            return;
        }
        if (transaction == 0
                || operation.transactionId() != transaction
                || operation.version() != transaction
                || operation.expectedCount() != ordinal
                || searchGroup != null)
            throw new IOException("Source outcome or mutation count mismatch");
        requireCompleteExpansion();
        boolean aborted = operation.kind() == TRANSACTION_ABORT;
        if (knownAbort && !aborted)
            throw new IOException("Source outcome differs from the captured Abort");
        if (aborted) {
            abortedTransactions++;
            abortedWrites += superseded;
        } else coalescedWrites += superseded;
        int retained = 0;
        for (Operation member : pending) {
            if (member == null) continue;
            if (aborted) {
                if (member.kind() == SEARCH) retainAbortRead(member);
                else abortedWrites++;
            } else
                pending.set(
                        retained++, member.kind() == SEARCH ? member : member.withExpansion(0, 1));
        }
        if (!aborted) {
            pending.subList(retained, pending.size()).clear();
            transactions.accept(transaction, pending);
            lastCommittedVersion = transaction;
        }
        pending.clear();
        lastWrites.clear();
        lastVersion = transaction;
        transaction = 0;
        knownAbort = false;
    }

    private void retainAbortRead(Operation operation) throws IOException {
        output.accept(operation.withTransaction(0, 0));
        retainedAbortReads++;
    }

    private static Operation snapshot(Operation operation) {
        return IndexOperationTrace.search(
                        operation.sourceEvent(),
                        operation.table(),
                        operation.index(),
                        operation.range(),
                        operation.key(),
                        operation.readTimestamp(),
                        operation.expectedCount(),
                        operation.flags() & ~TRANSACTION_LOCAL_SEARCH | SNAPSHOT_SEARCH,
                        operation.expansionPosition(),
                        operation.expansionSize())
                .withTransaction(operation.transactionId(), operation.mutationOrdinal())
                .withWorkUnitId(operation.workUnitId());
    }

    private java.util.List<Operation> privateWrites(Operation read) {
        var selected =
                new java.util.TreeMap<com.google.protobuf.ByteString, Operation>(
                        com.google.protobuf.ByteString.unsignedLexicographicalComparator());
        for (var latest : lastWrites.values()) {
            var write = latest.operation();
            if (!read.containsWrite(write)) continue;
            var key =
                    new org.sibench.trace.IndexEntry(
                                    write.table(), write.index(), write.indexedValue(), write.key())
                            .bytes();
            selected.put(key, IndexOperationTrace.privateWrite(write));
        }
        return java.util.List.copyOf(selected.values());
    }

    private void mutation(Operation operation) throws IOException {
        if (transaction == 0
                || operation.transactionId() != transaction
                || operation.version() != transaction
                || operation.mutationOrdinal() < 1)
            throw new IOException("Mutation missing matching source group/version");
        if (operation.expansionSize() < 1
                || operation.expansionSize() > MAX_TRANSACTION_OPERATIONS
                || operation.expansionPosition() < 0
                || operation.expansionPosition() >= operation.expansionSize())
            throw new IOException("Invalid index maintenance width");
        if (operation.mutationOrdinal() != ordinal) {
            requireCompleteExpansion();
            if (operation.mutationOrdinal() != ordinal + 1
                    || operation.index() != 0
                    || operation.expansionPosition() != 0)
                throw new IOException("Non-contiguous source mutation");
            ordinal = operation.mutationOrdinal();
            mutation = operation;
            expansionMembers = 0;
        } else if (mutation == null
                || operation.expansionSize() != mutation.expansionSize()
                || operation.expansionPosition() != expansionMembers
                || operation.table() != mutation.table()
                || !operation.key().equals(mutation.key())
                || operation.rowId() != mutation.rowId()
                || operation.sourceEvent() != mutation.sourceEvent()
                || operation.workUnitId() != mutation.workUnitId()
                || operation.index() <= 0
                || operation.flags() != mutation.flags()
                || operation.kind() != mutation.kind() && operation.kind() != LOGICAL_DELETE
                || operation.kind() != LOGICAL_DELETE
                        && (operation.file() != mutation.file()
                                || operation.position() != mutation.position())
                || operation.kind() == LOGICAL_DELETE
                        && (operation.file() != 0 || operation.position() != 0))
            throw new IOException("Invalid index maintenance identity/position");
        if (operation.index() > 0 && expansionMembers > 0) {
            if (operation.index() < previousExpansion.index()
                    || operation.index() > previousExpansion.index() + 1
                    || operation.index() == previousExpansion.index()
                            && (previousExpansion.kind() != LOGICAL_DELETE
                                    || operation.kind() != UPSERT
                                    || Objects.equals(
                                            previousExpansion.indexedValue(),
                                            operation.indexedValue())))
                throw new IOException("Invalid secondary delete/write expansion");
        }
        expansionMembers++;
        previousExpansion = operation;
    }

    private void search(Operation operation) throws IOException {
        boolean local = (operation.flags() & TRANSACTION_LOCAL_SEARCH) != 0;
        if (transaction != 0) {
            requireCompleteExpansion();
            if (operation.transactionId() != transaction || operation.mutationOrdinal() != ordinal)
                throw new IOException("Search source transaction position mismatch");
            if (local && (ordinal == 0 || operation.readTimestamp() >= transaction))
                throw new IOException("Invalid source snapshot read point");
        } else if (operation.transactionId() != 0 || operation.mutationOrdinal() != 0 || local)
            throw new IOException("Transaction-local search outside source group");
        // A standalone snapshot has the same resolved-source dependency as one inside a group.
        if (operation.readTimestamp() > lastVersion
                || !local
                        && operation.readTimestamp() != lastVersion
                        && (operation.flags() & SNAPSHOT_SEARCH) == 0)
            throw new IOException("Search requires an available source snapshot");
        if (!operation.grouped()) return;
        if (operation.expansionPosition() != searchMembers)
            throw new IOException("Search group member out of order");
        if (searchGroup == null) searchGroup = operation;
        else {
            int shared = INTERSECT_GROUP | UNION_GROUP | SNAPSHOT_SEARCH | TRANSACTION_LOCAL_SEARCH;
            if (operation.sourceEvent() != searchGroup.sourceEvent()
                    || operation.table() != searchGroup.table()
                    || operation.workUnitId() != searchGroup.workUnitId()
                    || operation.readTimestamp() != searchGroup.readTimestamp()
                    || operation.expectedCount() != searchGroup.expectedCount()
                    || operation.expansionSize() != searchGroup.expansionSize()
                    || operation.transactionId() != searchGroup.transactionId()
                    || operation.mutationOrdinal() != searchGroup.mutationOrdinal()
                    || (operation.flags() & shared) != (searchGroup.flags() & shared))
                throw new IOException("Inconsistent search group member");
        }
        if (++searchMembers == operation.expansionSize()) {
            searchGroup = null;
            searchMembers = 0;
        }
    }

    private void requireCompleteExpansion() throws IOException {
        if (mutation != null && expansionMembers != mutation.expansionSize())
            throw new IOException("Incomplete index maintenance unit");
    }

    void finish() throws IOException {
        if (transaction != 0 || searchGroup != null || knownAbort)
            throw new IOException("Incomplete source transaction or search group");
    }

    long lastCommittedVersion() {
        return lastCommittedVersion;
    }

    Map<String, Long> statistics() {
        return Map.of(
                "aborted_transactions",
                abortedTransactions,
                "excluded_aborted_writes",
                abortedWrites,
                "retained_rollback_search_members",
                retainedAbortReads,
                "transaction_local_search_members",
                localSearches,
                "coalesced_writes",
                coalescedWrites,
                "peak_buffered_operations",
                peakBuffered);
    }
}
