package com.example.mq.tasks.test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Прямой SQL к базам тестов заданий: проверка результата «на земле»,
 * не через REST (модель тестов: SQL — допустимый прямой способ).
 *
 * <p>Подключение одноразовое (JDBC, без пула) — тестам достаточно
 * точечных SELECT'ов.
 */
public final class Sql {

    private Sql() {
    }

    /** Первое значение первой строки (null, если строк нет). */
    public static Object one(String jdbcUrl, String user, String password,
                             String sql, Object... params) {
        try (Connection c = DriverManager.getConnection(jdbcUrl, user, password);
             PreparedStatement ps = c.prepareStatement(sql)) {
            setParams(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("SQL: " + sql, e);
        }
    }

    /** {@code SELECT count(*) ...} как int. */
    public static int count(String jdbcUrl, String user, String password,
                            String sql, Object... params) {
        Object value = one(jdbcUrl, user, password, sql, params);
        return value == null ? 0 : ((Number) value).intValue();
    }

    /** UPDATE/INSERT/DELETE — число затронутых строк. */
    public static int update(String jdbcUrl, String user, String password,
                             String sql, Object... params) {
        try (Connection c = DriverManager.getConnection(jdbcUrl, user, password);
             PreparedStatement ps = c.prepareStatement(sql)) {
            setParams(ps, params);
            return ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("SQL: " + sql, e);
        }
    }

    /** Первая строка как {@code Map<имя_колонки, значение>} (null, если строк нет). */
    public static Map<String, Object> row(String jdbcUrl, String user, String password,
                                          String sql, Object... params) {
        try (Connection c = DriverManager.getConnection(jdbcUrl, user, password);
             PreparedStatement ps = c.prepareStatement(sql)) {
            setParams(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                java.sql.ResultSetMetaData md = rs.getMetaData();
                Map<String, Object> m = new HashMap<>();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    m.put(md.getColumnLabel(i).toLowerCase(Locale.ROOT), rs.getObject(i));
                }
                return m;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("SQL: " + sql, e);
        }
    }

    /** {@code WHERE col IN (?, ?, ...)} — список из N знаков вопроса. */
    public static String inClause(int n) {
        StringBuilder sb = new StringBuilder("IN (");
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('?');
        }
        return sb.append(')').toString();
    }

    private static void setParams(PreparedStatement ps, Object... params) throws SQLException {
        for (int i = 0; i < params.length; i++) {
            ps.setObject(i + 1, params[i]);
        }
    }
}
