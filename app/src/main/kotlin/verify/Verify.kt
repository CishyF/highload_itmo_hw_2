package ru.itmo.highload.hw2.verify

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import ru.itmo.highload.hw2.Json
import ru.itmo.highload.hw2.VerifyConfig
import ru.itmo.highload.hw2.consumer.DltHeaders
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.time.ZonedDateTime
import java.util.Properties

class Verify(private val cfg: VerifyConfig, private val args: List<String>) {

    fun run(): Int {
        println("${cfg.githubLogin} ${ZonedDateTime.now()}")
        println()

        val lag = waitForLag(if ("--wait" in args) 120 else 0)

        val dlt = readDlt()
        DriverManager.getConnection(cfg.db.url, cfg.db.user, cfg.db.password).use { db ->
            val sink = loadSink(db)
            section("Итоговая статистика")

            println("Уникальных событий в sink:             ${sink.values.sumOf { it.size }}")
            println("Пользователей в sink:                  ${sink.size}")
            println("Сообщений в DLT (всего / уникальные):  ${dlt.total} / ${dlt.events.size}")
            println("Отставание группы '${cfg.topic}':            $lag")

            checkGaps(sink, dlt)
            checkDuplicates(db)
            checkOrder(db)
            distribution(db)

            val poisonInSink = dlt.events.keys.count { (u, s) -> sink[u]?.contains(s) == true }
            section("Дополнительные проверки")
            println("Событий одновременно в sink и DLT: $poisonInSink (ожидается 0)")
            dlt.errors.forEach { (k, v) ->
                println("Причина отправки в DLT: $k -> $v")
            }
        }
        return 0
    }

    private fun checkGaps(sink: Map<String, Set<Long>>, dlt: DltContent) {
        section("1. Пропуски seq по user_id (нет ни в sink, ни в events.dlt = потеряно)")
        val dltByUser = dlt.events.keys.groupBy({ it.first }, { it.second }).mapValues { it.value.toSet() }
        val users = sink.keys + dltByUser.keys
        var lost = 0L
        var usersWithGaps = 0
        var coveredByDlt = 0L
        val examples = mutableListOf<String>()
        for (u in users.sorted()) {
            val s = sink[u].orEmpty()
            val d = dltByUser[u].orEmpty()
            val max = maxOf(s.maxOrNull() ?: 0, d.maxOrNull() ?: 0)
            val missing = (1..max).filter { it !in s && it !in d }
            coveredByDlt += (1..max).count { it !in s && it in d }
            if (missing.isNotEmpty()) {
                usersWithGaps++
                lost += missing.size
                if (examples.size < 10) examples += "  $u: пропущенный seq ${compact(missing)} (максимальный seq $max)"
            }
        }
        println("Проверено пользователей:               ${users.size}")
        println("Seq отсутствуют в sink, найдены в DLT: $coveredByDlt (poison -> не потеряно)")
        println("Пользователей с пропусками:            $usersWithGaps")
        println("Потеряно событий:                      $lost")
        examples.forEach(::println)
        println(
            if (lost == 0L)
                "OK: Пропусков нет"
            else
                "FAIL: Потеряно событий: $lost"
        )
    }

    private fun checkDuplicates(db: Connection) {
        section("2. Повторные доставки, отброшенные дедупликацией (event_id уже есть в sink)")
        val total = db.scalar("SELECT count(*) FROM duplicate_attempts")
        println("Отброшено дубликатов: $total")
        db.rows("SELECT consumer_pod, partition, count(*) FROM duplicate_attempts GROUP BY 1,2 ORDER BY 1,2")
            .forEach { println("  ${it[0]} партиция ${it[1]}: ${it[2]}") }
    }

    private fun checkOrder(db: Connection) {
        section("3. Нарушения порядка (меньший seq записан в sink после большего seq того же пользователя)")
        val sql = """
            WITH w AS (
              SELECT user_id, seq, write_order,
                     max(seq) OVER (PARTITION BY user_id ORDER BY write_order
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS max_before
              FROM processed_events)
            SELECT user_id, count(*) FROM w WHERE seq < max_before GROUP BY user_id ORDER BY 2 DESC
        """.trimIndent()
        val perUser = db.rows(sql)
        val total = perUser.sumOf { (it[1] as Number).toLong() }
        println("Нарушений порядка:       $total")
        println("Затронуто пользователей: ${perUser.size}")
        perUser.take(5).forEach { println("  ${it[0]}: ${it[1]}") }
    }

    private fun distribution(db: Connection) {
        section("Распределение (контейнер консьюмера x партиция)")
        db.rows("SELECT consumer_pod, partition, count(*) FROM processed_events GROUP BY 1,2 ORDER BY 1,2")
            .forEach { println("  ${it[0]} партиция ${it[1]}: ${it[2]}") }
    }

    private fun loadSink(db: Connection): Map<String, Set<Long>> {
        val res = HashMap<String, MutableSet<Long>>()
        db.createStatement().use { st ->
            st.fetchSize = 10_000
            st.executeQuery("SELECT user_id, seq FROM processed_events").use { rs ->
                while (rs.next()) res.getOrPut(rs.getString(1)) { HashSet() }.add(rs.getLong(2))
            }
        }
        return res
    }

    private class DltContent(val total: Long, val events: Map<Pair<String, Long>, String>, val errors: Map<String, Int>)

    private fun readDlt(): DltContent {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java)
        }
        var total = 0L
        val events = HashMap<Pair<String, Long>, String>()
        val errors = HashMap<String, Int>()
        KafkaConsumer<ByteArray, ByteArray>(props).use { c ->
            val tps = c.partitionsFor(cfg.dltTopic).map { TopicPartition(it.topic(), it.partition()) }
            c.assign(tps)
            c.seekToBeginning(tps)
            val end = c.endOffsets(tps)
            while (tps.any { c.position(it) < end.getValue(it) }) {
                for (r in c.poll(Duration.ofSeconds(1))) {
                    total++
                    val e = Json.decode(r.value())
                    val err = r.headers().lastHeader(DltHeaders.ERROR_CLASS)?.value()?.let { String(it) } ?: "?"
                    events[e.userId to e.seq] = e.eventId.toString()
                    errors.merge(err.substringAfterLast('.'), 1, Int::plus)
                }
            }
        }
        return DltContent(total, events, errors)
    }

    private fun waitForLag(timeoutSec: Int): Long {
        val props = Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap) }
        Admin.create(props).use { admin ->
            val deadline = System.currentTimeMillis() + timeoutSec * 1000L
            while (true) {
                val committed = admin.listConsumerGroupOffsets(cfg.groupId).partitionsToOffsetAndMetadata().get()
                val tps = admin.describeTopics(listOf(cfg.topic)).allTopicNames().get().getValue(cfg.topic)
                    .partitions().map { TopicPartition(cfg.topic, it.partition()) }
                val ends = admin.listOffsets(tps.associateWith { OffsetSpec.latest() }).all().get()
                val lag = tps.sumOf { ends.getValue(it).offset() - (committed[it]?.offset() ?: 0L) }
                if (lag == 0L || System.currentTimeMillis() > deadline) {
                    if (lag > 0) println("WARNING: Отставание группы консьюмеров составляет \$lag — результаты еще не окончательные (остановите продюсеров и используйте --wait)\n")
                    return lag
                }
                println("Ожидание обработки накопившихся сообщений консьюмерами, lag=$lag ...")
                Thread.sleep(5000)
            }
        }
    }

    private fun section(title: String) = println("\n=== $title ===")

    private fun compact(xs: List<Long>): String =
        if (xs.size <= 8) xs.joinToString(",") else xs.take(8).joinToString(",") + ",... (${xs.size})"

    private fun Connection.scalar(sql: String): Long =
        createStatement().use { st -> st.executeQuery(sql).use { rs -> rs.next(); rs.getLong(1) } }

    private fun Connection.rows(sql: String): List<List<Any?>> =
        createStatement().use { st ->
            st.executeQuery(sql).use { rs ->
                val n = rs.metaData.columnCount
                buildList { while (rs.next()) add((1..n).map { rs.getObject(it) }) }
            }
        }
}
