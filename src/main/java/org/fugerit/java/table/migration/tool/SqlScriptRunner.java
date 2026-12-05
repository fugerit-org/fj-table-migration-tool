package org.fugerit.java.table.migration.tool;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility to execute classpath SQL initialization scripts (such as H2 schema and test data).
 */
public final class SqlScriptRunner {

    private static final Logger LOGGER = LoggerFactory.getLogger(SqlScriptRunner.class);

    private SqlScriptRunner() {
    }

    public static void executeClasspathScript(ConnectionFactory connectionFactory, String resourcePath)
            throws IOException, SQLException, DAOException {
        List<String> statements = parseStatements(resourcePath);
        try (Connection conn = connectionFactory.getConnection()) {
            conn.setAutoCommit(false);
            executeAll(conn, statements, resourcePath);
        }
    }

    private static void executeAll(Connection conn, List<String> statements, String resourcePath) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            for (String sql : statements) {
                stmt.execute(sql);
            }
            conn.commit();
            LOGGER.info("Executed SQL script '{}' ({} statements)", resourcePath, statements.size());
        } catch (SQLException ex) {
            rollbackSafely(conn, ex);
            throw ex;
        }
    }

    private static void rollbackSafely(Connection conn, SQLException primary) {
        try {
            conn.rollback();
        } catch (SQLException rollbackEx) {
            primary.addSuppressed(rollbackEx);
            LOGGER.error("Rollback failed while executing SQL script", rollbackEx);
        }
    }

    private static List<String> parseStatements(String resourcePath) throws IOException {
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        if (cl == null) {
            cl = SqlScriptRunner.class.getClassLoader();
        }
        try (InputStream in = cl.getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IOException("SQL script resource not found on classpath: " + resourcePath);
            }
            return readSqlStatements(in);
        }
    }

    private static List<String> readSqlStatements(InputStream in) throws IOException {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                appendLine(current, statements, line);
            }
        }
        String remaining = current.toString().trim();
        if (!remaining.isEmpty()) {
            statements.add(remaining);
        }
        return statements;
    }

    private static void appendLine(StringBuilder current, List<String> statements, String line) {
        String trimmed = line.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("--")) {
            return;
        }
        current.append(line).append('\n');
        if (trimmed.endsWith(";")) {
            String sql = current.toString().trim();
            sql = sql.substring(0, sql.length() - 1).trim();
            if (!sql.isEmpty()) {
                statements.add(sql);
            }
            current.setLength(0);
        }
    }

}
