package org.andreaesposito.pgmq.jdbc.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import org.junit.jupiter.api.Test;

class PgmqJdbcClientRetryTest {

	private static final long SENT_MSG_ID = 42L;
	private static final Json MSG = new Json("{\"retry\":\"me\"}");

	@Test
	void autocommitRetriesTransientErrorAndReturnsResult() throws SQLException {
		FakeConnection connection = new FakeConnection(true, new SQLTimeoutException("first attempt timed out"));

		List<Long> ids = new PgmqJdbcClient(connection.proxy(), 0, 1).send("queue", MSG);

		assertEquals(List.of(SENT_MSG_ID), ids);
	}

	@Test
	void openTransactionPropagatesFirstTransientErrorWithoutRetry() {
		SQLTimeoutException firstFailure = new SQLTimeoutException("statement timed out");
		FakeConnection connection = new FakeConnection(false, firstFailure);
		PgmqJdbcClient client = new PgmqJdbcClient(connection.proxy(), 0, 3);

		SQLException thrown = assertThrows(SQLException.class, () -> client.send("queue", MSG));

		assertSame(firstFailure, thrown);
	}

	@Test
	void autocommitPropagatesLastTransientErrorOnceRetriesAreExhausted() {
		SQLTimeoutException lastFailure = new SQLTimeoutException("third attempt timed out");
		FakeConnection connection = new FakeConnection(true, new SQLTimeoutException("first attempt timed out"),
				new SQLTimeoutException("second attempt timed out"), lastFailure, new SQLTimeoutException("never reached"));
		PgmqJdbcClient client = new PgmqJdbcClient(connection.proxy(), 0, 2);

		SQLException thrown = assertThrows(SQLException.class, () -> client.send("queue", MSG));

		assertSame(lastFailure, thrown);
	}

	@Test
	void nonTransientErrorIsNeverRetried() {
		SQLException nonTransientFailure = new SQLException("syntax error");
		FakeConnection connection = new FakeConnection(true, nonTransientFailure);
		PgmqJdbcClient client = new PgmqJdbcClient(connection.proxy(), 0, 3);

		SQLException thrown = assertThrows(SQLException.class, () -> client.send("queue", MSG));

		assertSame(nonTransientFailure, thrown);
	}

	@Test
	void transactionOpenedAfterClientCreationDisablesRetry() {
		SQLTransientException firstFailure = new SQLTransientException("transient failure");
		FakeConnection connection = new FakeConnection(true, firstFailure);
		PgmqJdbcClient client = new PgmqJdbcClient(connection.proxy(), 0, 3);
		connection.setAutoCommit(false);

		SQLException thrown = assertThrows(SQLException.class, () -> client.send("queue", MSG));

		assertSame(firstFailure, thrown);
	}

	@Test
	void autocommitEnabledAfterClientCreationEnablesRetry() throws SQLException {
		FakeConnection connection = new FakeConnection(false, new SQLTransientException("transient failure"));
		PgmqJdbcClient client = new PgmqJdbcClient(connection.proxy(), 0, 1);
		connection.setAutoCommit(true);

		List<Long> ids = client.send("queue", MSG);

		assertEquals(List.of(SENT_MSG_ID), ids);
	}

	private static final class FakeConnection {

		private final Deque<SQLException> scriptedFailures;
		private boolean autoCommit;

		FakeConnection(boolean autoCommit, SQLException... scriptedFailures) {
			this.autoCommit = autoCommit;
			this.scriptedFailures = new ArrayDeque<>(List.of(scriptedFailures));
		}

		void setAutoCommit(boolean autoCommit) {
			this.autoCommit = autoCommit;
		}

		Connection proxy() {
			return fake(Connection.class, (proxy, method, args) -> switch (method.getName()) {
			case "getAutoCommit" -> autoCommit;
			case "prepareStatement" -> preparedStatement();
			default -> throw new UnsupportedOperationException(method.getName());
			});
		}

		private PreparedStatement preparedStatement() {
			return fake(PreparedStatement.class, (proxy, method, args) -> switch (method.getName()) {
			case "executeQuery" -> executeQuery();
			case "setQueryTimeout", "setObject", "setArray", "close" -> null;
			default -> throw new UnsupportedOperationException(method.getName());
			});
		}

		private ResultSet executeQuery() throws SQLException {
			if (!scriptedFailures.isEmpty())
				throw scriptedFailures.pop();
			return singleRowResultSet();
		}

		private static ResultSet singleRowResultSet() {
			boolean[] consumed = { false };
			return fake(ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "next" -> {
				boolean hasRow = !consumed[0];
				consumed[0] = true;
				yield hasRow;
			}
			case "getLong" -> SENT_MSG_ID;
			case "close" -> null;
			default -> throw new UnsupportedOperationException(method.getName());
			});
		}

		private static <T> T fake(Class<T> type, InvocationHandler handler) {
			return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, handler));
		}
	}
}
