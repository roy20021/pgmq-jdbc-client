package org.andreaesposito.pgmq.jdbc.client;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

public record TopicMessageId(String queueName, long msgId) {

	public static List<TopicMessageId> extract(ResultSet rs) throws SQLException {
		List<TopicMessageId> results = new ArrayList<>();
		while (rs.next()) {
			results.add(new TopicMessageId(rs.getString("queue_name"), rs.getLong("msg_id")));
		}
		return results;
	}
}
