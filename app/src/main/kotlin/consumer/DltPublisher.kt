package ru.itmo.highload.hw2.consumer

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringSerializer
import java.util.Properties
import java.util.concurrent.TimeUnit

object DltHeaders {
    const val ORIGINAL_TOPIC = "dlt.original.topic"
    const val ORIGINAL_PARTITION = "dlt.original.partition"
    const val ORIGINAL_OFFSET = "dlt.original.offset"
    const val ERROR_CLASS = "dlt.error.class"
    const val ERROR_MESSAGE = "dlt.error.message"
    const val ATTEMPTS = "dlt.attempts"
    const val CONSUMER_POD = "dlt.consumer.pod"
}

class DltPublisher(bootstrap: String, private val dltTopic: String, private val podId: String) : AutoCloseable {
    private val producer = KafkaProducer<String?, ByteArray>(
        Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
            put(ProducerConfig.CLIENT_ID_CONFIG, "$podId-dlt")
            put(ProducerConfig.ACKS_CONFIG, "all")
            put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer::class.java)
        },
    )

    fun publish(record: ConsumerRecord<String?, ByteArray>, error: Throwable, attempts: Int) {
        val out = ProducerRecord(dltTopic, record.key(), record.value())
        record.headers().forEach { out.headers().add(it) }
        out.headers()
            .add(DltHeaders.ORIGINAL_TOPIC, record.topic().toByteArray())
            .add(DltHeaders.ORIGINAL_PARTITION, record.partition().toString().toByteArray())
            .add(DltHeaders.ORIGINAL_OFFSET, record.offset().toString().toByteArray())
            .add(DltHeaders.ERROR_CLASS, error.javaClass.name.toByteArray())
            .add(DltHeaders.ERROR_MESSAGE, (error.message ?: "").toByteArray())
            .add(DltHeaders.ATTEMPTS, attempts.toString().toByteArray())
            .add(DltHeaders.CONSUMER_POD, podId.toByteArray())
        producer.send(out).get(60, TimeUnit.SECONDS)
    }

    override fun close() = producer.close()
}
