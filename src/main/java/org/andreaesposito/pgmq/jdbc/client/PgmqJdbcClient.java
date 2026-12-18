package org.andreaesposito.pgmq.jdbc.client;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.postgresql.core.Oid;
import org.postgresql.util.PGobject;

/**
 * A JDBC-only client for the PGMQ Extension
 */
public class PgmqJdbcClient {

	private final int queryTimeoutSeconds;

	private final Connection connection;

	public PgmqJdbcClient(Connection connection) {
		this(connection, 0);
	}

	public PgmqJdbcClient(Connection connection, int queryTimeoutSeconds) {
		this.connection = Objects.requireNonNull(connection, "Connection must not be null");
		if (queryTimeoutSeconds < 0)
			throw new IllegalArgumentException("timeout must be >= 0");
		this.queryTimeoutSeconds = queryTimeoutSeconds;
	}

	/* Sending Messages */
	public List<Long> send(String queueName, Json msg) throws SQLException {
		String sql = "SELECT pgmq.send(queue_name => ?, msg => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msg);
	}

	public List<Long> send(String queueName, Json msg, int delay) throws SQLException {
		String sql = "SELECT pgmq.send(queue_name => ?, msg => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msg, delay);
	}

	public List<Long> send(String queueName, Json msg, OffsetDateTime delay) throws SQLException {
		String sql = "SELECT pgmq.send(queue_name => ?, msg => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msg, delay);
	}

	public List<Long> send(String queueName, Json msg, Json headers) throws SQLException {
		String sql = "SELECT pgmq.send(queue_name => ?, msg => ?, headers => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msg, headers);
	}

	public List<Long> send(String queueName, Json msg, Json headers, int delay) throws SQLException {
		String sql = "SELECT pgmq.send(queue_name => ?, msg => ?, headers => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msg, headers, delay);
	}

	public List<Long> send(String queueName, Json msg, Json headers, OffsetDateTime delay) throws SQLException {
		String sql = "SELECT pgmq.send(queue_name => ?, msg => ?, headers => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msg, headers, delay);
	}

	public List<Long> sendBatch(String queueName, Json[] msgs) throws SQLException {
		String sql = "SELECT pgmq.send_batch(queue_name => ?, msgs => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgs);
	}

	public List<Long> sendBatch(String queueName, Json[] msgs, int delay) throws SQLException {
		String sql = "SELECT pgmq.send_batch(queue_name => ?, msgs => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgs, delay);
	}

	public List<Long> sendBatch(String queueName, Json[] msgs, OffsetDateTime delay) throws SQLException {
		String sql = "SELECT pgmq.send_batch(queue_name => ?, msgs => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgs, delay);
	}

	public List<Long> sendBatch(String queueName, Json[] msgs, Json[] headers) throws SQLException {
		requireSameLength(msgs, headers);
		String sql = "SELECT pgmq.send_batch(queue_name => ?, msgs => ?, headers => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgs, headers);
	}

	public List<Long> sendBatch(String queueName, Json[] msgs, Json[] headers, int delay) throws SQLException {
		requireSameLength(msgs, headers);
		String sql = "SELECT pgmq.send_batch(queue_name => ?, msgs => ?, headers => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgs, headers, delay);
	}

	public List<Long> sendBatch(String queueName, Json[] msgs, Json[] headers, OffsetDateTime delay) throws SQLException {
		requireSameLength(msgs, headers);
		String sql = "SELECT pgmq.send_batch(queue_name => ?, msgs => ?, headers => ?, delay => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgs, headers, delay);
	}

	/* Reading Messages */
	public List<MessageRecord> read(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> read(String queueName, int visibilityTimeoutSeconds, int qty, Json conditional) throws SQLException {
		String sql = "SELECT * FROM pgmq.read(queue_name => ?, vt => ?, qty => ?, conditional => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, conditional);
	}

	public List<MessageRecord> readWithPoll(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_with_poll(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readWithPoll(String queueName, int visibilityTimeoutSeconds, int qty, Json conditional) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_with_poll(queue_name => ?, vt => ?, qty => ?, conditional => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, conditional);
	}

	public List<MessageRecord> readWithPoll(String queueName, int visibilityTimeoutSeconds, int qty, int maxPollSeconds, int pollIntervalMs) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_with_poll(queue_name => ?, vt => ?, qty => ?, max_poll_seconds => ?, poll_interval_ms => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, maxPollSeconds, pollIntervalMs);
	}

	public List<MessageRecord> readWithPoll(String queueName, int visibilityTimeoutSeconds, int qty, int maxPollSeconds, int pollIntervalMs, Json conditional) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_with_poll(queue_name => ?, vt => ?, qty => ?, max_poll_seconds => ?, poll_interval_ms => ?, conditional => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, maxPollSeconds, pollIntervalMs, conditional);
	}

	public Optional<MessageRecord> pop(String queueName) throws SQLException {
		String sql = "SELECT * FROM pgmq.pop(queue_name => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName).stream().findFirst();
	}

	public List<MessageRecord> pop(String queueName, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.pop(queue_name => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, qty);
	}

	public List<MessageRecord> readGrouped(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readGroupedWithPoll(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_with_poll(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readGroupedWithPoll(String queueName, int visibilityTimeoutSeconds, int qty, int maxPollSeconds, int pollIntervalMs) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_with_poll(queue_name => ?, vt => ?, qty => ?, max_poll_seconds => ?, poll_interval_ms => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, maxPollSeconds, pollIntervalMs);
	}

	public List<MessageRecord> readGroupedRr(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_rr(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readGroupedRrWithPoll(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_rr_with_poll(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readGroupedRrWithPoll(String queueName, int visibilityTimeoutSeconds, int qty, int maxPollSeconds, int pollIntervalMs) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_rr_with_poll(queue_name => ?, vt => ?, qty => ?, max_poll_seconds => ?, poll_interval_ms => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, maxPollSeconds, pollIntervalMs);
	}

	public List<MessageRecord> readGroupedHead(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_head(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readGroupedHeadWithPoll(String queueName, int visibilityTimeoutSeconds, int qty) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_head_with_poll(queue_name => ?, vt => ?, qty => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty);
	}

	public List<MessageRecord> readGroupedHeadWithPoll(String queueName, int visibilityTimeoutSeconds, int qty, int maxPollSeconds, int pollIntervalMs) throws SQLException {
		String sql = "SELECT * FROM pgmq.read_grouped_head_with_poll(queue_name => ?, vt => ?, qty => ?, max_poll_seconds => ?, poll_interval_ms => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, visibilityTimeoutSeconds, qty, maxPollSeconds, pollIntervalMs);
	}

	/* Deleting/Archiving Messages */
	public boolean delete(String queueName, long msgId) throws SQLException {
		String sql = "SELECT pgmq.delete(queue_name => ?, msg_id => ?)";
		return executeQuery(BOOLEAN_EXTRACTOR, sql, queueName, msgId).getFirst();
	}

	public List<Long> delete(String queueName, long[] msgId) throws SQLException {
		String sql = "SELECT pgmq.delete(queue_name => ?, msg_ids => ?::bigint[])";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgId);
	}

	public Long purge(String queueName) throws SQLException {
		String sql = "SELECT pgmq.purge_queue(queue_name => ?)";
		return executeQuery(LONG_EXTRACTOR, sql, queueName).getFirst();
	}

	public boolean archive(String queueName, long msgId) throws SQLException {
		String sql = "SELECT pgmq.archive(queue_name => ?, msg_id => ?)";
		return executeQuery(BOOLEAN_EXTRACTOR, sql, queueName, msgId).getFirst();
	}

	public List<Long> archive(String queueName, long[] msgIds) throws SQLException {
		String sql = "SELECT * FROM pgmq.archive(queue_name => ?, msg_ids => ?::bigint[])";
		return executeQuery(LONG_EXTRACTOR, sql, queueName, msgIds);
	}

	/* Queue Management */
	public void create(String queueName) throws SQLException {
		String sql = "SELECT pgmq.create(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public void createUnlogged(String queueName) throws SQLException {
		String sql = "SELECT pgmq.create_unlogged(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public void createPartitioned(String queueName) throws SQLException {
		String sql = "SELECT pgmq.create_partitioned(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public void createPartitioned(String queueName, String partitionInterval, String retentionInterval) throws SQLException {
		String sql = "SELECT pgmq.create_partitioned(queue_name => ?, partition_interval => ?, retention_interval => ?)";
		executeQuery(sql, queueName, partitionInterval, retentionInterval);
	}

	public void createPartitioned(String queueName, String partitionInterval, String retentionInterval, int premake) throws SQLException {
		String sql = "SELECT pgmq.create_partitioned(queue_name => ?, partition_interval => ?, retention_interval => ?, premake => ?)";
		executeQuery(sql, queueName, partitionInterval, retentionInterval, premake);
	}

	public void convertArchivePartitioned(String queueName) throws SQLException {
		String sql = "SELECT pgmq.convert_archive_partitioned(table_name => ?)";
		executeQuery(sql, queueName);
	}

	public void convertArchivePartitioned(String queueName, String partitionInterval, String retentionInterval) throws SQLException {
		String sql = "SELECT pgmq.convert_archive_partitioned(table_name => ?, partition_interval => ?, retention_interval => ?)";
		executeQuery(sql, queueName, partitionInterval, retentionInterval);
	}

	public void convertArchivePartitioned(String queueName, String partitionInterval, String retentionInterval, int leadingPartition) throws SQLException {
		String sql = "SELECT pgmq.convert_archive_partitioned(table_name => ?, partition_interval => ?, retention_interval => ?, leading_partition => ?)";
		executeQuery(sql, queueName, partitionInterval, retentionInterval, leadingPartition);
	}

	public void validateQueueName(String queueName) throws SQLException {
		String sql = "SELECT pgmq.validate_queue_name(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public boolean drop(String queueName) throws SQLException {
		String sql = "SELECT pgmq.drop_queue(queue_name => ?)";
		return executeQuery(BOOLEAN_EXTRACTOR, sql, queueName).getFirst();
	}

	public void createFifoIndex(String queueName) throws SQLException {
		String sql = "SELECT pgmq.create_fifo_index(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public void createFifoIndexesAll() throws SQLException {
		String sql = "SELECT pgmq.create_fifo_indexes_all()";
		executeQuery(sql);
	}

	/* Utilities */
	public List<QueueRecord> listQueues() throws SQLException {
		String sql = "SELECT * FROM pgmq.list_queues()";
		return executeQuery(QueueRecord::extract, sql);
	}

	public MetricResult metrics(String queueName) throws SQLException {
		String sql = "SELECT * FROM pgmq.metrics(queue_name => ?)";
		return executeQuery(MetricResult::extract, sql, queueName).getFirst();
	}

	public List<MetricResult> metricsAll() throws SQLException {
		String sql = "SELECT * FROM pgmq.metrics_all()";
		return executeQuery(MetricResult::extract, sql);
	}

	public Optional<MessageRecord> setVisibilityTimeout(String queueName, long msgId, int visibilityTimeoutSeconds) throws SQLException {
		String sql = "SELECT * FROM pgmq.set_vt(queue_name => ?, msg_id => ?, vt => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, msgId, visibilityTimeoutSeconds).stream().findFirst();
	}

	public Optional<MessageRecord> setVisibilityTimeout(String queueName, long msgId, OffsetDateTime visibilityTimeout) throws SQLException {
		String sql = "SELECT * FROM pgmq.set_vt(queue_name => ?, msg_id => ?, vt => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, msgId, visibilityTimeout).stream().findFirst();
	}

	public List<MessageRecord> setVisibilityTimeout(String queueName, long[] msgIds, int visibilityTimeoutSeconds) throws SQLException {
		String sql = "SELECT * FROM pgmq.set_vt(queue_name => ?, msg_ids => ?::bigint[], vt => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, msgIds, visibilityTimeoutSeconds);
	}

	public List<MessageRecord> setVisibilityTimeout(String queueName, long[] msgIds, OffsetDateTime visibilityTimeout) throws SQLException {
		String sql = "SELECT * FROM pgmq.set_vt(queue_name => ?, msg_ids => ?::bigint[], vt => ?)";
		return executeQuery(MessageRecord::extract, sql, queueName, msgIds, visibilityTimeout);
	}

	/* Insert Notifications */
	public void enableNotifyInsert(String queueName) throws SQLException {
		String sql = "SELECT pgmq.enable_notify_insert(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public void enableNotifyInsert(String queueName, int throttleIntervalMs) throws SQLException {
		String sql = "SELECT pgmq.enable_notify_insert(queue_name => ?, throttle_interval_ms => ?)";
		executeQuery(sql, queueName, throttleIntervalMs);
	}

	public void updateNotifyInsert(String queueName, int throttleIntervalMs) throws SQLException {
		String sql = "SELECT pgmq.update_notify_insert(queue_name => ?, throttle_interval_ms => ?)";
		executeQuery(sql, queueName, throttleIntervalMs);
	}

	public void disableNotifyInsert(String queueName) throws SQLException {
		String sql = "SELECT pgmq.disable_notify_insert(queue_name => ?)";
		executeQuery(sql, queueName);
	}

	public List<NotifyInsertThrottle> listNotifyInsertThrottles() throws SQLException {
		String sql = "SELECT * FROM pgmq.list_notify_insert_throttles()";
		return executeQuery(NotifyInsertThrottle::extract, sql);
	}

	public void notifyInsert(String queueName) throws SQLException {
		String sql = "SELECT pg_notify(?, NULL)";
		executeQuery(sql, insertChannel(queueName));
	}

	public void listen(String queueName) throws SQLException {
		executeStatement("LISTEN " + quoteIdentifier(insertChannel(queueName)));
	}

	public void unlisten(String queueName) throws SQLException {
		executeStatement("UNLISTEN " + quoteIdentifier(insertChannel(queueName)));
	}

	public Set<String> pollInsertNotifications(int timeoutMs) throws SQLException {
		if (timeoutMs <= 0)
			throw new IllegalArgumentException("timeoutMs must be > 0");
		PGNotification[] notifications = connection.unwrap(PGConnection.class).getNotifications(timeoutMs);
		Set<String> queueNames = new LinkedHashSet<>();
		for (PGNotification notification : Objects.requireNonNullElse(notifications, new PGNotification[0])) {
			queueNameOfInsertChannel(notification.getName()).ifPresent(queueNames::add);
		}
		return queueNames;
	}

	/* Topics */
	public void bindTopic(String pattern, String queueName) throws SQLException {
		String sql = "SELECT pgmq.bind_topic(pattern => ?, queue_name => ?)";
		executeQuery(sql, pattern, queueName);
	}

	public boolean unbindTopic(String pattern, String queueName) throws SQLException {
		String sql = "SELECT pgmq.unbind_topic(pattern => ?, queue_name => ?)";
		return executeQuery(BOOLEAN_EXTRACTOR, sql, pattern, queueName).getFirst();
	}

	public int sendTopic(String routingKey, Json msg) throws SQLException {
		String sql = "SELECT pgmq.send_topic(routing_key => ?, msg => ?)";
		return executeQuery(INTEGER_EXTRACTOR, sql, routingKey, msg).getFirst();
	}

	public int sendTopic(String routingKey, Json msg, int delay) throws SQLException {
		String sql = "SELECT pgmq.send_topic(routing_key => ?, msg => ?, delay => ?)";
		return executeQuery(INTEGER_EXTRACTOR, sql, routingKey, msg, delay).getFirst();
	}

	public int sendTopic(String routingKey, Json msg, Json headers, int delay) throws SQLException {
		String sql = "SELECT pgmq.send_topic(routing_key => ?, msg => ?, headers => ?, delay => ?)";
		return executeQuery(INTEGER_EXTRACTOR, sql, routingKey, msg, headers, delay).getFirst();
	}

	public List<TopicMessageId> sendBatchTopic(String routingKey, Json[] msgs) throws SQLException {
		String sql = "SELECT * FROM pgmq.send_batch_topic(routing_key => ?, msgs => ?)";
		return executeQuery(TopicMessageId::extract, sql, routingKey, msgs);
	}

	public List<TopicMessageId> sendBatchTopic(String routingKey, Json[] msgs, int delay) throws SQLException {
		String sql = "SELECT * FROM pgmq.send_batch_topic(routing_key => ?, msgs => ?, delay => ?)";
		return executeQuery(TopicMessageId::extract, sql, routingKey, msgs, delay);
	}

	public List<TopicMessageId> sendBatchTopic(String routingKey, Json[] msgs, OffsetDateTime delay) throws SQLException {
		String sql = "SELECT * FROM pgmq.send_batch_topic(routing_key => ?, msgs => ?, delay => ?)";
		return executeQuery(TopicMessageId::extract, sql, routingKey, msgs, delay);
	}

	public List<TopicMessageId> sendBatchTopic(String routingKey, Json[] msgs, Json[] headers) throws SQLException {
		requireSameLength(msgs, headers);
		String sql = "SELECT * FROM pgmq.send_batch_topic(routing_key => ?, msgs => ?, headers => ?)";
		return executeQuery(TopicMessageId::extract, sql, routingKey, msgs, headers);
	}

	public List<TopicMessageId> sendBatchTopic(String routingKey, Json[] msgs, Json[] headers, int delay) throws SQLException {
		requireSameLength(msgs, headers);
		String sql = "SELECT * FROM pgmq.send_batch_topic(routing_key => ?, msgs => ?, headers => ?, delay => ?)";
		return executeQuery(TopicMessageId::extract, sql, routingKey, msgs, headers, delay);
	}

	public List<TopicMessageId> sendBatchTopic(String routingKey, Json[] msgs, Json[] headers, OffsetDateTime delay) throws SQLException {
		requireSameLength(msgs, headers);
		String sql = "SELECT * FROM pgmq.send_batch_topic(routing_key => ?, msgs => ?, headers => ?, delay => ?)";
		return executeQuery(TopicMessageId::extract, sql, routingKey, msgs, headers, delay);
	}

	public List<TopicBinding> listTopicBindings() throws SQLException {
		String sql = "SELECT * FROM pgmq.list_topic_bindings()";
		return executeQuery(TopicBinding::extract, sql);
	}

	public List<TopicBinding> listTopicBindings(String queueName) throws SQLException {
		String sql = "SELECT * FROM pgmq.list_topic_bindings(queue_name => ?)";
		return executeQuery(TopicBinding::extract, sql, queueName);
	}

	public List<RoutingMatch> testRouting(String routingKey) throws SQLException {
		String sql = "SELECT * FROM pgmq.test_routing(routing_key => ?)";
		return executeQuery(RoutingMatch::extract, sql, routingKey);
	}

	public void validateRoutingKey(String routingKey) throws SQLException {
		String sql = "SELECT pgmq.validate_routing_key(routing_key => ?)";
		executeQuery(sql, routingKey);
	}

	public void validateTopicPattern(String pattern) throws SQLException {
		String sql = "SELECT pgmq.validate_topic_pattern(pattern => ?)";
		executeQuery(sql, pattern);
	}

	/* Client's internals */
	private static interface SqlExtractor<T> {
		List<T> extract(ResultSet rs) throws SQLException;
	}

	private static interface SqlColumnReader<T> {
		T read(ResultSet rs, int columnIndex) throws SQLException;
	}

	private static <T> SqlExtractor<T> firstColumnExtractor(SqlColumnReader<T> columnReader) {
		return rs -> {
			List<T> results = new ArrayList<>();
			while (rs.next()) {
				results.add(columnReader.read(rs, 1));
			}
			return results;
		};
	}

	private static final SqlExtractor<Long> LONG_EXTRACTOR = firstColumnExtractor(ResultSet::getLong);

	private static final SqlExtractor<Integer> INTEGER_EXTRACTOR = firstColumnExtractor(ResultSet::getInt);

	private static final SqlExtractor<Boolean> BOOLEAN_EXTRACTOR = firstColumnExtractor(ResultSet::getBoolean);

	private static final String INSERT_CHANNEL_PREFIX = "pgmq.q_";
	private static final String INSERT_CHANNEL_SUFFIX = ".INSERT";

	private static String insertChannel(String queueName) {
		return INSERT_CHANNEL_PREFIX + queueName + INSERT_CHANNEL_SUFFIX;
	}

	private static Optional<String> queueNameOfInsertChannel(String channel) {
		if (!channel.startsWith(INSERT_CHANNEL_PREFIX) || !channel.endsWith(INSERT_CHANNEL_SUFFIX))
			return Optional.empty();
		return Optional.of(channel.substring(INSERT_CHANNEL_PREFIX.length(), channel.length() - INSERT_CHANNEL_SUFFIX.length()));
	}

	private static String quoteIdentifier(String identifier) {
		return "\"" + identifier.replace("\"", "\"\"") + "\"";
	}

	private static void requireSameLength(Json[] msgs, Json[] headers) {
		if (msgs.length != headers.length)
			throw new IllegalArgumentException("msgs and headers must be the same length");
	}

	private <T> List<T> executeQuery(SqlExtractor<T> extractor, String sqlTemplate, Object... params) throws SQLException {
		try (PreparedStatement ps = connection.prepareStatement(sqlTemplate)) {
			ps.setQueryTimeout(queryTimeoutSeconds);
			for (int i = 0; i < params.length; i++) {
				if (params[i] instanceof Json(String value)) {
					PGobject pgObject = new PGobject();
					pgObject.setType(Oid.toString(Oid.JSONB));
					pgObject.setValue(value);
					ps.setObject(i + 1, pgObject);
				} else if (params[i] instanceof Json[] jsons) {
					String[] values = Arrays.stream(jsons).map(Json::value).toArray(String[]::new);
					ps.setArray(i + 1, connection.createArrayOf(Oid.toString(Oid.JSONB), values));
				} else if (params[i] instanceof String text) {
					PGobject pgObject = new PGobject();
					pgObject.setType(Oid.toString(Oid.TEXT));
					pgObject.setValue(text);
					ps.setObject(i + 1, pgObject);
				} else {
					ps.setObject(i + 1, params[i]);
				}
			}
			try (ResultSet rs = ps.executeQuery()) {
				return extractor.extract(rs);
			}
		}
	}

	private void executeQuery(String sqlTemplate, Object... params) throws SQLException {
		executeQuery(rs -> null, sqlTemplate, params);
	}

	private void executeStatement(String sql) throws SQLException {
		try (Statement statement = connection.createStatement()) {
			statement.setQueryTimeout(queryTimeoutSeconds);
			statement.execute(sql);
		}
	}
}
