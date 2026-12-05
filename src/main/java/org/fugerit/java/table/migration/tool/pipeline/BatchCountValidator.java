package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.SQLException;
import java.sql.Statement;

/**
 * Validates update counts returned by JDBC {@link java.sql.PreparedStatement#executeBatch()},
 * accepting Oracle-style {@link Statement#SUCCESS_NO_INFO} entries while rejecting failures or zero counts.
 */
public final class BatchCountValidator {

    private BatchCountValidator() {
    }

    public static void validate(int[] counts, int expectedCount, String operation, long batchNumber)
            throws SQLException {
        if (counts == null || counts.length != expectedCount) {
            throw new SQLException(String.format(
                    "Batch #%d %s count mismatch: expected %d, got %d",
                    batchNumber, operation, expectedCount, counts == null ? 0 : counts.length));
        }
        for (int i = 0; i < counts.length; i++) {
            int count = counts[i];
            if (count == Statement.EXECUTE_FAILED || count == 0) {
                throw new SQLException(String.format(
                        "Batch #%d %s failed at item index %d (updateCount=%d)",
                        batchNumber, operation, i, count));
            }
        }
    }

}
