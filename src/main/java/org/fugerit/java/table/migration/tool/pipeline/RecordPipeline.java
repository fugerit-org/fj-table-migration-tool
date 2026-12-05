package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Composable, record-by-record processing pipeline that executes an ordered chain of
 * {@link RecordFilter}s around a sequence of {@link RecordTransformer}s and a destination
 * {@link RecordWriter}.
 */
public final class RecordPipeline implements AutoCloseable {

    private final List<RecordFilter> filters;
    private final List<RecordTransformer> transformers;
    private final RecordWriter writer;

    private RecordPipeline(Builder builder) {
        this.filters = Collections.unmodifiableList(new ArrayList<>(builder.filters));
        this.transformers = Collections.unmodifiableList(new ArrayList<>(builder.transformers));
        this.writer = Objects.requireNonNull(builder.writer, "writer must not be null");
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Evaluates and processes a single source record through the filter chain,
     * transformation steps, and destination writer.
     */
    public RecordStatus process(MigrationRecord sourceRecord, RecordPipelineContext context) throws SQLException {
        Objects.requireNonNull(sourceRecord, "sourceRecord must not be null");
        Objects.requireNonNull(context, "context must not be null");
        return proceedAt(0, sourceRecord, context);
    }

    /**
     * Flushes any batched operations in the destination writer followed by all filters.
     */
    public void flushBatch(int expectedCount, long batchNumber, RecordPipelineContext context) throws SQLException {
        writer.flushBatch(expectedCount, batchNumber, context);
        for (RecordFilter filter : filters) {
            filter.flushBatch(expectedCount, batchNumber, context);
        }
    }

    /**
     * Releases resources held by the destination writer and all registered filters.
     */
    @Override
    public void close() throws SQLException {
        SQLException primary = closeWriterQuietly();
        for (RecordFilter filter : filters) {
            primary = closeFilterQuietly(filter, primary);
        }
        if (primary != null) {
            throw primary;
        }
    }

    public List<RecordFilter> getFilters() {
        return filters;
    }

    public List<RecordTransformer> getTransformers() {
        return transformers;
    }

    public RecordWriter getWriter() {
        return writer;
    }

    private RecordStatus proceedAt(int index, MigrationRecord record, RecordPipelineContext context)
            throws SQLException {
        if (index < filters.size()) {
            RecordFilter currentFilter = filters.get(index);
            return currentFilter.doFilter(record, context,
                    (nextRecord, nextContext) -> proceedAt(index + 1, nextRecord, nextContext));
        }
        return executeTransformAndWrite(record, context);
    }

    private RecordStatus executeTransformAndWrite(MigrationRecord record, RecordPipelineContext context)
            throws SQLException {
        MigrationRecord current = record;
        for (RecordTransformer transformer : transformers) {
            current = transformer.transform(current, context);
            if (current == null) {
                return RecordStatus.SKIPPED;
            }
        }
        writer.write(current, context);
        return RecordStatus.PROCESSED;
    }

    private SQLException closeWriterQuietly() {
        try {
            writer.close();
            return null;
        } catch (SQLException ex) {
            return ex;
        }
    }

    private SQLException closeFilterQuietly(RecordFilter filter, SQLException primary) {
        try {
            filter.close();
            return primary;
        } catch (SQLException ex) {
            if (primary == null) {
                return ex;
            }
            primary.addSuppressed(ex);
            return primary;
        }
    }

    public static final class Builder {

        private final List<RecordFilter> filters = new ArrayList<>();
        private final List<RecordTransformer> transformers = new ArrayList<>();
        private RecordWriter writer;

        private Builder() {
        }

        public Builder addFilter(RecordFilter filter) {
            this.filters.add(Objects.requireNonNull(filter, "filter must not be null"));
            return this;
        }

        public Builder addFilters(List<RecordFilter> additionalFilters) {
            Objects.requireNonNull(additionalFilters, "additionalFilters must not be null");
            for (RecordFilter filter : additionalFilters) {
                addFilter(filter);
            }
            return this;
        }

        public Builder addTransformer(RecordTransformer transformer) {
            this.transformers.add(Objects.requireNonNull(transformer, "transformer must not be null"));
            return this;
        }

        public Builder addTransformers(List<RecordTransformer> additionalTransformers) {
            Objects.requireNonNull(additionalTransformers, "additionalTransformers must not be null");
            for (RecordTransformer transformer : additionalTransformers) {
                addTransformer(transformer);
            }
            return this;
        }

        public Builder writer(RecordWriter writer) {
            this.writer = Objects.requireNonNull(writer, "writer must not be null");
            return this;
        }

        public RecordPipeline build() {
            return new RecordPipeline(this);
        }

    }

}
