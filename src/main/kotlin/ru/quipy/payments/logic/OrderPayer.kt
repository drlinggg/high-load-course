package ru.quipy.payments.logic

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.FunctionCounter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    meterRegistry: MeterRegistry,
    @Value("\${payment.service-name}") private val serviceName: String,
    @Value("\${payment.executor.pool-size:64}") poolSize: Int,
    @Value("\${payment.executor.queue-capacity:100000}") queueCapacity: Int,
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    private val rejectedTasks = Counter.builder("payment_executor_rejections")
        .description("Tasks that found the payment executor queue full")
        .tag("service", serviceName)
        .register(meterRegistry)
    private val failedTasks = Counter.builder("payment_executor_task_failures")
        .description("Payment executor tasks that finished with an exception")
        .tag("service", serviceName)
        .register(meterRegistry)
    private val blockingRejectionHandler = CallerBlockingRejectedExecutionHandler(Duration.ofSeconds(1))
    private val paymentExecutor = ThreadPoolExecutor(
        poolSize,
        poolSize,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(queueCapacity),
        NamedThreadFactory("payment-submission-executor"),
    ) { task, executor ->
        rejectedTasks.increment()
        blockingRejectionHandler.rejectedExecution(task, executor)
    }.apply {
        prestartAllCoreThreads()
    }

    init {
        Gauge.builder("payment_executor_active_threads", paymentExecutor) { it.activeCount.toDouble() }
            .description("Threads currently executing payment tasks")
            .tag("service", serviceName)
            .register(meterRegistry)
        Gauge.builder("payment_executor_pool_size", paymentExecutor) { it.poolSize.toDouble() }
            .description("Current payment executor pool size")
            .tag("service", serviceName)
            .register(meterRegistry)
        Gauge.builder("payment_executor_queue_size", paymentExecutor) { it.queue.size.toDouble() }
            .description("Payment tasks waiting in the executor queue")
            .tag("service", serviceName)
            .register(meterRegistry)
        Gauge.builder("payment_executor_queue_capacity", paymentExecutor) {
            (it.queue.size + it.queue.remainingCapacity()).toDouble()
        }
            .description("Maximum number of tasks in the payment executor queue")
            .tag("service", serviceName)
            .register(meterRegistry)
        FunctionCounter.builder("payment_executor_completed_tasks", paymentExecutor) { it.completedTaskCount.toDouble() }
            .description("Payment tasks completed by the executor")
            .tag("service", serviceName)
            .register(meterRegistry)
    }

    fun tryReserve(paymentId: UUID, deadline: Long) = paymentService.tryReserve(paymentId, deadline)

    fun releaseReservation(paymentId: UUID) = paymentService.releaseReservation(paymentId)

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        paymentExecutor.execute {
            try {
                val createdEvent = paymentESService.create {
                    it.create(
                        paymentId,
                        orderId,
                        amount
                    )
                }
                logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            } catch (e: Exception) {
                failedTasks.increment()
                logger.error("Payment executor task failed for payment $paymentId", e)
            } finally {
                paymentService.releaseReservation(paymentId)
            }
        }
        return createdAt
    }
}
