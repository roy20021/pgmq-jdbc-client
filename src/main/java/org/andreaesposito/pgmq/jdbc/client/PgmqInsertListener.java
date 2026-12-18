package org.andreaesposito.pgmq.jdbc.client;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Consumer;

/**
 * Delivers PGMQ insert notifications to a consumer from a virtual thread that owns a dedicated connection
 */
public final class PgmqInsertListener implements AutoCloseable {

	private static final int POLL_TIMEOUT_MS = 500;

	private final PgmqJdbcClient client;
	private final List<String> queueNames;
	private final Consumer<String> onInsert;
	private final Consumer<Exception> onError;
	private final Thread pollingThread;
	private volatile boolean running = true;
	private volatile boolean pollingFailed = false;

	private PgmqInsertListener(PgmqJdbcClient client, List<String> queueNames, Consumer<String> onInsert, Consumer<Exception> onError) {
		this.client = client;
		this.queueNames = queueNames;
		this.onInsert = onInsert;
		this.onError = onError;
		this.pollingThread = Thread.ofVirtual().name("pgmq-insert-listener").unstarted(this::deliverUntilClosed);
	}

	public static PgmqInsertListener start(Connection connection, List<String> queueNames, Consumer<String> onInsert, Consumer<Exception> onError)
			throws SQLException {
		if (!connection.getAutoCommit())
			throw new IllegalArgumentException("connection must be in autocommit, notifications are delivered only between transactions");
		PgmqJdbcClient client = new PgmqJdbcClient(connection);
		for (String queueName : queueNames)
			client.listen(queueName);
		PgmqInsertListener listener = new PgmqInsertListener(client, List.copyOf(queueNames), onInsert, onError);
		listener.pollingThread.start();
		return listener;
	}

	@Override
	public void close() throws SQLException {
		running = false;
		awaitPollingThreadUnlessClosingFromIt();
		if (pollingFailed)
			return;
		for (String queueName : queueNames)
			client.unlisten(queueName);
	}

	private void awaitPollingThreadUnlessClosingFromIt() {
		if (Thread.currentThread() == pollingThread)
			return;
		try {
			pollingThread.join();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	private void deliverUntilClosed() {
		try {
			while (running)
				client.pollInsertNotifications(POLL_TIMEOUT_MS).forEach(this::deliver);
		} catch (SQLException e) {
			pollingFailed = true;
			onError.accept(e);
		}
	}

	private void deliver(String queueName) {
		try {
			onInsert.accept(queueName);
		} catch (RuntimeException e) {
			onError.accept(e);
		}
	}
}
