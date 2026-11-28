package ru.itmo.highload.hw2.consumer

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import ru.itmo.highload.hw2.Event
import ru.itmo.highload.hw2.Json
import java.time.Duration
import java.util.Properties
import ru.itmo.highload.hw2.ConsumerConfig as AppConfig

class PoisonEventException(msg: String) : RuntimeException(msg)

private class InfraException(cause: Throwable) : RuntimeException(cause.message, cause)

class ConsumerApp(private val cfg: AppConfig) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val consumer = KafkaConsumer<String?, ByteArray>(
        Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
            put(ConsumerConfig.GROUP_ID_CONFIG, cfg.groupId)
            put(ConsumerConfig.CLIENT_ID_CONFIG, cfg.podId)
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor::class.java.name)
            put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000)
            put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3_000)
            put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100)
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer::class.java)
        },
    )
    private val sink = Sink(cfg.db, cfg.podId)
    private val dlt = DltPublisher(cfg.bootstrap, cfg.dltTopic, cfg.podId)
    private val processed = HashMap<TopicPartition, OffsetAndMetadata>()
    private val owned = HashSet<TopicPartition>()

    @Volatile private var running = true

    private val listener = object : ConsumerRebalanceListener {
        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            val toCommit = processed.filterKeys { it in partitions }
            if (toCommit.isNotEmpty()) commit(toCommit, "revoke")
            log.info(
                "REBALANCE: {} (зафиксированы offsets перед передачей партиций: {})",
                partitions.sortedBy { it.partition() },
                describe(toCommit)
            )
            partitions.forEach { processed.remove(it); owned.remove(it) }
        }

        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
            owned.addAll(partitions)
            if (partitions.isNotEmpty()) {
                val committed = consumer.committed(partitions.toSet())
                partitions.sortedBy { it.partition() }.forEach { tp ->
                    log.info(
                        "REBALANCE: назначена партиция {}, продолжение с committed offset {}",
                        tp,
                        committed[tp]?.offset() ?: "не задан (auto.offset.reset=earliest)"
                    )
                }
            }
        }

        override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
            log.warn(
                "REBALANCE: потеряны партиции {} (offset не фиксируем)",
                partitions.sortedBy { it.partition() }
            )
            partitions.forEach { processed.remove(it); owned.remove(it) }
        }
    }

    fun run() {
        log.info("Консьюмер {} запущен: group={}, delay={}ms, maxAttempts={}", cfg.podId, cfg.groupId, cfg.processingDelayMs, cfg.maxAttempts)

        val mainThread = Thread.currentThread()
        Runtime.getRuntime().addShutdownHook(Thread {
            running = false
            consumer.wakeup()
            mainThread.join(30_000)
        })

        consumer.subscribe(listOf(cfg.topic), listener)
        try {
            while (running) {
                val records = consumer.poll(Duration.ofMillis(500))
                for (tp in records.partitions()) {
                    for (rec in records.records(tp)) {
                        if (tp !in owned) break
                        if (!handle(rec)) {
                            consumer.seek(tp, rec.offset())
                            Thread.sleep(1000)
                            break
                        }
                        processed[tp] = OffsetAndMetadata(rec.offset() + 1)
                    }
                }
                if (processed.isNotEmpty()) commit(processed.toMap(), "batch")
            }
        } catch (_: WakeupException) {
        } finally {
            if (processed.isNotEmpty()) commit(processed.toMap(), "shutdown")
            consumer.close()
            dlt.close()
            sink.close()
            log.info("Консьюмер {} остановлен", cfg.podId)
        }
    }

    private fun handle(rec: ConsumerRecord<String?, ByteArray>): Boolean {
        var lastError: Throwable? = null
        for (attempt in 1..cfg.maxAttempts) {
            try {
                val event = process(rec)
                try {
                    sink.write(event, rec.topic(), rec.partition(), rec.offset())
                } catch (ex: Exception) {
                    throw InfraException(ex)
                }
                return true
            } catch (ex: InfraException) {
                log.error("Sink недоступен для {}-{}@{}: {}, повторим обработку с этого offset", rec.topic(), rec.partition(), rec.offset(), ex.message)
                return false
            } catch (ex: Exception) {
                lastError = ex
                log.warn("Ошибка обработки {}-{}@{}: попытка {}/{}: {}", rec.topic(), rec.partition(), rec.offset(), attempt, cfg.maxAttempts, ex.message)
                if (attempt < cfg.maxAttempts) {
                    Thread.sleep(100L * attempt)
                }
            }
        }
        return try {
            dlt.publish(rec, lastError!!, cfg.maxAttempts)
            log.warn("Сообщение отправлено в DLT: {}-{}@{} после {} попыток: {}", rec.topic(), rec.partition(), rec.offset(), cfg.maxAttempts, lastError.message)
            true
        } catch (ex: Exception) {
            log.error("Не удалось отправить сообщение в DLT для {}-{}@{}: {}, повторим обработку с этого offset", rec.topic(), rec.partition(), rec.offset(), ex.message)
            false
        }
    }

    private fun process(rec: ConsumerRecord<String?, ByteArray>): Event {
        val event = Json.decode(rec.value())
        if (cfg.processingDelayMs > 0) Thread.sleep(cfg.processingDelayMs)
        if (event.isPoison) throw PoisonEventException("poison event ${event.eventId} (user=${event.userId}, seq=${event.seq})")
        return event
    }

    private fun commit(offsets: Map<TopicPartition, OffsetAndMetadata>, reason: String) {
        try {
            consumer.commitSync(offsets)
            if (reason != "batch") log.info("Committed ({}) {}", reason, describe(offsets))
            offsets.keys.forEach { processed.remove(it) }
        } catch (ex: WakeupException) {
            throw ex
        } catch (ex: Exception) {
            log.warn("Commited ({}) failed: {}: {}", reason, ex.javaClass.simpleName, ex.message)
        }
    }

    private fun describe(o: Map<TopicPartition, OffsetAndMetadata>) =
        o.entries.sortedBy { it.key.partition() }.joinToString { "${it.key}=${it.value.offset()}" }.ifEmpty { "nothing" }
}
