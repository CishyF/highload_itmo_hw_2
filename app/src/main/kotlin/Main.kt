package ru.itmo.highload.hw2

import ru.itmo.highload.hw2.consumer.ConsumerApp
import ru.itmo.highload.hw2.producer.ProducerApp
import ru.itmo.highload.hw2.verify.Verify
import kotlin.system.exitProcess

fun main(args: Array<String>) {
    when (val mode = Config.str("MODE", "producer")) {
        "producer" -> ProducerApp(Config.producer()).run()
        "consumer" -> ConsumerApp(Config.consumer()).run()
        "verify" -> exitProcess(Verify(Config.verify(), args.toList()).run())
        else -> {
            System.err.println("Неизвестный MODE=$mode (доступны producer|consumer|verify)")
            exitProcess(2)
        }
    }
}
