package ru.quipy.payments.logic

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class PaymentEventRecorder(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    meterRegistry: MeterRegistry,
    @Value("\${payment.event-executor.pool-size:8}") poolSize: Int,
    @Value("\${payment.event-executor.queue-capacity:250000}") queueCapacity: Int,
    @Value("\${payment.service-name}") serviceName: String,
) {
    private val logger = LoggerFactory.getLogger(PaymentEventRecorder::class.java)
    private val failures = Counter.builder("payment_event_executor_task_failures")
        .description("Payment event persistence tasks that finished with an exception")
        .tag("service", serviceName)
        .register(meterRegistry)
    private val rejections = Counter.builder("payment_event_executor_rejections")
        .description("Payment event tasks that found the bounded executor queue full")
        .tag("service", serviceName)
        .register(meterRegistry)
    private val executor = ThreadPoolExecutor(
        poolSize,
        poolSize,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(queueCapacity),
        NamedThreadFactory("payment-event-executor"),
    ) { task, executor ->
        rejections.increment()
        throw RejectedExecutionException("Payment event executor queue is full or shut down")
    }.apply { prestartAllCoreThreads() }
    private val chains = ConcurrentHashMap<UUID, CompletableFuture<Void>>()

    init {
        Gauge.builder("payment_event_executor_queue_size", executor) { it.queue.size.toDouble() }
            .tag("service", serviceName)
            .register(meterRegistry)
        Gauge.builder("payment_event_chains", chains) { it.size.toDouble() }
            .tag("service", serviceName)
            .register(meterRegistry)
    }

    fun created(paymentId: UUID, orderId: UUID, amount: Int) {
        val chain = CompletableFuture.runAsync({
            paymentESService.create { it.create(paymentId, orderId, amount) }
        }, executor)
        chains[paymentId] = chain
    }

    fun submitted(paymentId: UUID, transactionId: UUID, startedAt: Long, spentInQueue: Duration) {
        append(paymentId) {
            paymentESService.update(paymentId) {
                it.logSubmission(true, transactionId, startedAt, spentInQueue)
            }
        }
    }

    fun processed(paymentId: UUID, transactionId: UUID, success: Boolean, reason: String?, processedAt: Long) {
        val terminal = append(paymentId) {
            paymentESService.update(paymentId) {
                it.logProcessing(success, processedAt, transactionId, reason)
            }
        }
        terminal?.whenComplete { _, error ->
            if (error != null) {
                failures.increment()
                logger.error("Payment event persistence failed for payment $paymentId", error)
            }
            chains.remove(paymentId, terminal)
        }
    }

    private fun append(paymentId: UUID, task: () -> Unit): CompletableFuture<Void>? {
        var appended: CompletableFuture<Void>? = null
        chains.computeIfPresent(paymentId) { _, current ->
            current.thenRunAsync(task, executor).also { appended = it }
        }
        if (appended == null) {
            failures.increment()
            logger.error("Payment event chain is missing for payment $paymentId")
        }
        return appended
    }
}
