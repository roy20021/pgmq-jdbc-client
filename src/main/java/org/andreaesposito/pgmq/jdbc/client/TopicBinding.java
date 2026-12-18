package org.andreaesposito.pgmq.jdbc.client;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

public record TopicBinding(String pattern, String queueName, OffsetDateTime boundAt, String compiledRegex) {

	public static List<TopicBinding> extract(ResultSet rs) throws SQLException {
		List<TopicBinding> results = new ArrayList<>();
		while (rs.next()) {
			results.add(new TopicBinding(rs.getString("pattern"), rs.getString("queue_name"), rs.getObject("bound_at", OffsetDateTime.class), rs.getString("compiled_regex")));
		}
		return results;
	}
}
