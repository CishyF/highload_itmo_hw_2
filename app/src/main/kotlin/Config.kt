package ru.itmo.highload.hw2

object Config {
    fun str(name: String, default: String): String = System.getenv(name)?.takeIf { it.isNotBlank() } ?: default
    fun int(name: String, default: Int): Int = str(name, default.toString()).toInt()
    fun long(name: String, default: Long): Long = str(name, default.toString()).toLong()
    fun double(name: String, default: Double): Double = str(name, default.toString()).toDouble()

    private fun bootstrap() = str("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
    private fun db() = DbConfig(
        url = str("DB_URL", "jdbc:postgresql://postgres:5432/sink"),
        user = str("DB_USER", "sink"),
        password = str("DB_PASSWORD", "sink"),
    )

    fun producer() = ProducerConfig(
        podId = str("POD_ID", "producer-0"),
        producerIndex = int("PRODUCER_INDEX", 0),
        bootstrap = bootstrap(),
        topic = str("TOPIC", "events"),
        ratePerSec = double("RATE_PER_SEC", 50.0),
        users = int("USERS", 100),
        keyMode = KeyMode.valueOf(str("KEY_MODE", "user_id").uppercase()),
        poisonRate = double("POISON_RATE", 0.02),
    )

    fun consumer() = ConsumerConfig(
        podId = str("POD_ID", "consumer-0"),
        bootstrap = bootstrap(),
        topic = str("TOPIC", "events"),
        dltTopic = str("DLT_TOPIC", "events.dlt"),
        groupId = str("GROUP_ID", "events-processor"),
        processingDelayMs = long("PROCESSING_DELAY_MS", 10),
        maxAttempts = int("MAX_ATTEMPTS", 3),
        db = db(),
    )

    fun verify() = VerifyConfig(
        bootstrap = bootstrap(),
        topic = str("TOPIC", "events"),
        dltTopic = str("DLT_TOPIC", "events.dlt"),
        groupId = str("GROUP_ID", "events-processor"),
        githubLogin = str("GITHUB_LOGIN", "unknown"),
        db = db(),
    )
}

enum class KeyMode { USER_ID, NONE }

data class DbConfig(val url: String, val user: String, val password: String)

data class ProducerConfig(
    val podId: String,
    val producerIndex: Int,
    val bootstrap: String,
    val topic: String,
    val ratePerSec: Double,
    val users: Int,
    val keyMode: KeyMode,
    val poisonRate: Double,
)

data class ConsumerConfig(
    val podId: String,
    val bootstrap: String,
    val topic: String,
    val dltTopic: String,
    val groupId: String,
    val processingDelayMs: Long,
    val maxAttempts: Int,
    val db: DbConfig,
)

data class VerifyConfig(
    val bootstrap: String,
    val topic: String,
    val dltTopic: String,
    val groupId: String,
    val githubLogin: String,
    val db: DbConfig,
)
