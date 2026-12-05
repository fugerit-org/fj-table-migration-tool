package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.Connection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.fugerit.java.table.migration.tool.MigrationConfig;

/**
 * Shared execution context passed to {@link RecordFilter}, {@link RecordTransformer},
 * and {@link RecordWriter} components during a pipeline run.
 */
public final class RecordPipelineContext {

    private final MigrationConfig config;
    private final Connection destinationConnection;
    private final Connection sourceWriteConnection;
    private final boolean batchMode;
    private final Map<String, Integer> columnTypes;
    private final Map<String, Object> attributes = new HashMap<>();

    private RecordPipelineContext(Builder builder) {
        this.config = builder.config;
        this.destinationConnection = builder.destinationConnection;
        this.sourceWriteConnection = builder.sourceWriteConnection != null
                ? builder.sourceWriteConnection
                : builder.destinationConnection;
        this.batchMode = builder.batchMode;
        this.columnTypes = builder.columnTypes == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(builder.columnTypes);
    }

    public static Builder builder() {
        return new Builder();
    }

    public MigrationConfig getConfig() {
        return config;
    }

    public Connection getDestinationConnection() {
        return destinationConnection;
    }

    public Connection getSourceWriteConnection() {
        return sourceWriteConnection;
    }

    public boolean isSharedDataSource() {
        return destinationConnection != null && destinationConnection == sourceWriteConnection;
    }

    public boolean isBatchMode() {
        return batchMode;
    }

    public Map<String, Integer> getColumnTypes() {
        return Collections.unmodifiableMap(columnTypes);
    }

    public void overrideColumnType(String columnName, int sqlType) {
        columnTypes.put(MigrationRecord.normalizeKey(columnName), sqlType);
    }

    public Object getAttribute(String key) {
        Objects.requireNonNull(key, "key must not be null");
        return attributes.get(key);
    }

    public void setAttribute(String key, Object value) {
        Objects.requireNonNull(key, "key must not be null");
        attributes.put(key, value);
    }

    public static final class Builder {

        private MigrationConfig config;
        private Connection destinationConnection;
        private Connection sourceWriteConnection;
        private boolean batchMode;
        private Map<String, Integer> columnTypes;

        private Builder() {
        }

        public Builder config(MigrationConfig config) {
            this.config = config;
            return this;
        }

        public Builder destinationConnection(Connection destinationConnection) {
            this.destinationConnection = destinationConnection;
            return this;
        }

        public Builder sourceWriteConnection(Connection sourceWriteConnection) {
            this.sourceWriteConnection = sourceWriteConnection;
            return this;
        }

        public Builder batchMode(boolean batchMode) {
            this.batchMode = batchMode;
            return this;
        }

        public Builder columnTypes(Map<String, Integer> columnTypes) {
            this.columnTypes = columnTypes;
            return this;
        }

        public RecordPipelineContext build() {
            return new RecordPipelineContext(this);
        }

    }

}
