package org.fugerit.java.table.migration.tool;

/**
 * Summary statistics of a completed migration execution.
 */
public final class MigrationResult {

    private final long migratedRecords;
    private final long committedBatches;
    private final long elapsedMillis;

    public MigrationResult(long migratedRecords, long committedBatches, long elapsedMillis) {
        this.migratedRecords = migratedRecords;
        this.committedBatches = committedBatches;
        this.elapsedMillis = elapsedMillis;
    }

    public long getMigratedRecords() {
        return migratedRecords;
    }

    public long getCommittedBatches() {
        return committedBatches;
    }

    public long getElapsedMillis() {
        return elapsedMillis;
    }

    @Override
    public String toString() {
        return "MigrationResult{migratedRecords=" + migratedRecords + ", committedBatches=" + committedBatches
                + ", elapsedMillis=" + elapsedMillis + '}';
    }

}
