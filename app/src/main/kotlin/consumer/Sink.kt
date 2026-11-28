package ru.itmo.highload.hw2.consumer

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import ru.itmo.highload.hw2.DbConfig
import ru.itmo.highload.hw2.Event
import java.sql.Timestamp

class Sink(db: DbConfig, private val podId: String) : AutoCloseable {
    private val ds = HikariDataSource(HikariConfig().apply {
        jdbcUrl = db.url
        username = db.user
        password = db.password
        maximumPoolSize = 2
        connectionTimeout = 5_000
    })

    fun write(e: Event, topic: String, partition: Int, offset: Long): Boolean =
        ds.connection.use { c ->
            c.autoCommit = false
            try {
                val inserted = c.prepareStatement(
                    """
                    INSERT INTO processed_events
                        (event_id, user_id, seq, type, consumer_pod, topic, partition, "offset", produced_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (event_id) DO NOTHING
                    """.trimIndent(),
                ).use { st ->
                    st.setObject(1, e.eventId)
                    st.setString(2, e.userId)
                    st.setLong(3, e.seq)
                    st.setString(4, e.type.name.lowercase())
                    st.setString(5, podId)
                    st.setString(6, topic)
                    st.setInt(7, partition)
                    st.setLong(8, offset)
                    st.setTimestamp(9, Timestamp.from(e.producedAt))
                    st.executeUpdate() == 1
                }
                if (!inserted) {
                    c.prepareStatement(
                        """
                        INSERT INTO duplicate_attempts (event_id, consumer_pod, topic, partition, "offset")
                        VALUES (?, ?, ?, ?, ?)
                        """.trimIndent(),
                    ).use { st ->
                        st.setObject(1, e.eventId)
                        st.setString(2, podId)
                        st.setString(3, topic)
                        st.setInt(4, partition)
                        st.setLong(5, offset)
                        st.executeUpdate()
                    }
                }
                c.commit()
                inserted
            } catch (ex: Exception) {
                c.rollback()
                throw ex
            }
        }

    override fun close() = ds.close()
}
