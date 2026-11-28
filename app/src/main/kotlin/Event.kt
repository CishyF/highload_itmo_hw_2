package ru.itmo.highload.hw2

import com.fasterxml.jackson.annotation.JsonProperty
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import java.time.Instant
import java.util.UUID

enum class EventType {
    @JsonProperty("page_view") PAGE_VIEW,
    @JsonProperty("add_to_cart") ADD_TO_CART,
    @JsonProperty("purchase") PURCHASE,
}

data class Event(
    @JsonProperty("event_id") val eventId: UUID,
    @JsonProperty("user_id") val userId: String,
    val type: EventType,
    val seq: Long,
    @JsonProperty("produced_at") val producedAt: Instant,
    val payload: JsonNode,
) {
    val isPoison: Boolean get() = payload.path("poison").asBoolean(false)
}

object Json {
    val mapper = jacksonObjectMapper()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    fun encode(e: Event): ByteArray = mapper.writeValueAsBytes(e)
    fun decode(bytes: ByteArray): Event = mapper.readValue(bytes)
}
