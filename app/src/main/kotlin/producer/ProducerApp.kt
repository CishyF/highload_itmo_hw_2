package ru.itmo.highload.hw2.producer

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import ru.itmo.highload.hw2.Event
import ru.itmo.highload.hw2.EventType
import ru.itmo.highload.hw2.Json
import ru.itmo.highload.hw2.KeyMode
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport
import kotlin.random.Random
import ru.itmo.highload.hw2.ProducerConfig as AppConfig

class ProducerApp(private val cfg: AppConfig) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val runId = UUID.randomUUID().toString().take(6)
    private val users: List<String> = (0 until cfg.users).map { "p${cfg.producerIndex}-$runId-$it" }
    private val seqs = LongArray(cfg.users)

    @Volatile private var running = true

    private val sent = AtomicLong()
    private val acked = AtomicLong()
    private val failed = AtomicLong()

    private val producer = KafkaProducer<String?, ByteArray>(
        Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
            put(ProducerConfig.CLIENT_ID_CONFIG, cfg.podId)
            put(ProducerConfig.ACKS_CONFIG, "all")
            put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
            put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5)
            put(ProducerConfig.LINGER_MS_CONFIG, 5)
            put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer::class.java)
        },
    )

    fun run() {
        log.info("Продюсер {} запущен: runId={}, users={}, rate={}/s, keyMode={}, poisonRate={}",
            cfg.podId, runId, cfg.users, cfg.ratePerSec, cfg.keyMode, cfg.poisonRate)

        val mainThread = Thread.currentThread()
        Runtime.getRuntime().addShutdownHook(Thread {
            running = false
            mainThread.join(10_000)
            producer.flush()
            producer.close(Duration.ofSeconds(30))
            log.info("Продюсер остановлен: sent={}, acked={}, failed={}", sent.get(), acked.get(), failed.get())
        })

        val intervalNanos = (1_000_000_000.0 / cfg.ratePerSec).toLong()
        var next = System.nanoTime()
        while (running) {
            sendOne()
            next += intervalNanos
            val now = System.nanoTime()
            if (next > now) LockSupport.parkNanos(next - now)
            else if (now - next > 1_000_000_000L) next = now
        }
    }

    private fun sendOne() {
        val idx = Random.nextInt(users.size)
        val userId = users[idx]
        val seq = ++seqs[idx]
        val type = EventType.entries.random()
        val poison = Random.nextDouble() < cfg.poisonRate
        val payload = Json.mapper.createObjectNode().apply {
            when (type) {
                EventType.PAGE_VIEW -> put("url", "/item/${Random.nextInt(1000)}")
                EventType.ADD_TO_CART -> put("item_id", Random.nextInt(1000)).put("qty", Random.nextInt(1, 5))
                EventType.PURCHASE -> put("order_id", UUID.randomUUID().toString()).put("amount", Random.nextInt(100, 10000))
            }
            if (poison) put("poison", true)
        }
        val event = Event(UUID.randomUUID(), userId, type, seq, Instant.now(), payload)
        val key = if (cfg.keyMode == KeyMode.USER_ID) userId else null

        try {
            producer.send(ProducerRecord(cfg.topic, key, Json.encode(event))) { _, ex ->
                if (ex == null) {
                    acked.incrementAndGet();
                } else {
                    onError(event, ex)
                }
            }
        } catch (ex: Exception) {
            onError(event, ex)
        }
    }

    private fun onError(event: Event, ex: Exception) {
        failed.incrementAndGet()
        log.error("FAILED: Отправка event_id={} user_id={} seq={}: {}: {}",
            event.eventId, event.userId, event.seq, ex.javaClass.simpleName, ex.message)
    }
}
