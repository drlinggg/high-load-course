package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Gauge
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.common.utils.TokenBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.CompletionException
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong


class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
    responseExecutorPoolSize: Int,
    responseExecutorQueueCapacity: Int,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
        const val MAX_ATTEMPTS = 3
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val submissionRate = rateLimitPerSec.coerceAtLeast(1)
    private val parallelRequests = properties.parallelRequests
    private val highThroughputAsyncPath = accountName == "acc-12"
    private val pendingPayments = AtomicInteger()
    private val processingBudgetMillis = requestAverageProcessingTime.toMillis()
    private val requestTimeoutMillis = when (accountName) {
        "acc-7" -> processingBudgetMillis * 3 / 2
        "acc-12" -> processingBudgetMillis * 3
        else -> processingBudgetMillis * 2
    }
    private val clientTimeoutMillis = requestTimeoutMillis + 250
    private val shortProviderTailMillis = processingBudgetMillis + 500
    private val providerTailMillis = processingBudgetMillis * 2
    private val burstProviderTailMillis = processingBudgetMillis * 3
    private val shortDeadlineMillis = 3_000L
    private val burstDeadlineMillis = 20_000L
    private val burstQueueBudgetMillis = 20_000L
    private val burstQueueCapacity = submissionRate * burstQueueBudgetMillis / 1_000
    private val shortQueueCapacity = submissionRate
    private val dispatchRateLimiter = SlidingWindowRateLimiter(submissionRate.toLong(), Duration.ofMillis(1_025))
    private val retryAfterMillis = (1_000L + submissionRate - 1) / submissionRate
    private val nextRetryAt = AtomicLong()
    private val admissionRateLimiter = TokenBucketRateLimiter(
        submissionRate,
        parallelRequests,
        1,
        TimeUnit.SECONDS
    )
    private val requestLatency = DistributionSummary.builder("payment_external_request_duration_milliseconds")
        .description("External payment request duration")
        .baseUnit("milliseconds")
        .minimumExpectedValue(1.0)
        .maximumExpectedValue(requestTimeoutMillis.toDouble())
        .publishPercentiles(0.5, 0.85, 0.9, 0.95, 0.99)
        .publishPercentileHistogram()
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)
    private val retryCounter = Counter.builder("payment_external_retries")
        .description("External payment retries")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)
    private val timeoutCounter = Counter.builder("payment_external_timeouts")
        .description("External payment call timeouts")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)
    private val successCounter = Counter.builder("payment_external_outcomes")
        .description("Final external payment outcomes")
        .tags("service", serviceName, "accountName", accountName, "outcome", "SUCCESS")
        .register(meterRegistry)
    private val failureCounter = Counter.builder("payment_external_outcomes")
        .description("Final external payment outcomes")
        .tags("service", serviceName, "accountName", accountName, "outcome", "FAILURE")
        .register(meterRegistry)
    private val responseExecutorRejections = Counter.builder("payment_response_executor_rejections")
        .description("Response and retry tasks rejected by the bounded executor")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)
    private val http2ResponseCounter = Counter.builder("payment_http_responses")
        .description("External payment responses by negotiated HTTP protocol")
        .tags("service", serviceName, "accountName", accountName, "protocol", "HTTP_2")
        .register(meterRegistry)
    private val http1ResponseCounter = Counter.builder("payment_http_responses")
        .description("External payment responses by negotiated HTTP protocol")
        .tags("service", serviceName, "accountName", accountName, "protocol", "HTTP_1_1")
        .register(meterRegistry)
    private val responseExecutor = ThreadPoolExecutor(
        responseExecutorPoolSize,
        responseExecutorPoolSize,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(responseExecutorQueueCapacity),
        NamedThreadFactory("payment-response-executor-$accountName"),
        ThreadPoolExecutor.AbortPolicy(),
    ).apply { prestartAllCoreThreads() }

    override fun tryReserve(paymentId: UUID, deadline: Long): Long? {
        val now = now()
        if (deadline - now <= shortDeadlineMillis) {
            val maxPending = ((deadline - now - shortProviderTailMillis) * submissionRate / 1_000)
                .coerceIn(0L, shortQueueCapacity.toLong())
            while (true) {
                val pending = pendingPayments.get()
                if (pending.toLong() >= maxPending) return shortRetryAt(paymentId, now)
                if (pendingPayments.compareAndSet(pending, pending + 1)) return null
            }
        }
        val processingReserve = if (deadline - now >= burstDeadlineMillis) burstProviderTailMillis else providerTailMillis
        val deadlineCapacity = ((deadline - now - processingReserve) * submissionRate / 1_000).coerceAtLeast(1)
        val maxPending = if (deadline - now >= burstDeadlineMillis) {
            minOf(deadlineCapacity, burstQueueCapacity)
        } else {
            deadlineCapacity
        }
        while (true) {
            val pending = pendingPayments.get()
            if (pending.toLong() >= maxPending) return reserveRetryAt(now)
            if (pendingPayments.compareAndSet(pending, pending + 1)) break
        }
        if (deadline - now >= burstDeadlineMillis || admissionRateLimiter.tick()) return null
        pendingPayments.decrementAndGet()
        return reserveRetryAt(now)
    }

    private fun reserveRetryAt(now: Long, earliest: Long = now + retryAfterMillis): Long {
        while (true) {
            val current = nextRetryAt.get()
            val retryAt = maxOf(earliest, current)
            if (nextRetryAt.compareAndSet(current, retryAt + retryAfterMillis)) return retryAt
        }
    }

    private fun shortRetryAt(paymentId: UUID, now: Long): Long {
        val slot = Math.floorMod(paymentId.hashCode(), submissionRate)
        val jitterStepMillis = maxOf(10L, retryAfterMillis / 4)
        return now + jitterStepMillis * (slot + 1L)
    }

    override fun releaseReservation(paymentId: UUID) {
        pendingPayments.decrementAndGet()
    }

    private val rateLimiter = LeakingBucketRateLimiter(
        submissionRate.toLong(),
        Duration.ofSeconds(1),
        parallelRequests
    )
    private val window = OngoingWindow(parallelRequests)

    private val activeHttpCalls = AtomicInteger()
    private val httpClientExecutor = Executors.newFixedThreadPool(
        minOf(32, maxOf(4, Runtime.getRuntime().availableProcessors())),
        NamedThreadFactory("payment-http-client-$accountName"),
    )
    private val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(minOf(1_000L, requestTimeoutMillis)))
        .version(HttpClient.Version.HTTP_2)
        .executor(httpClientExecutor)
        .build()

    init {
        Gauge.builder("payment_http_running_calls", activeHttpCalls) { it.get().toDouble() }
            .tags("service", serviceName, "accountName", accountName)
            .register(meterRegistry)
        Gauge.builder("payment_response_executor_active_threads", responseExecutor) { it.activeCount.toDouble() }
            .tags("service", serviceName, "accountName", accountName)
            .register(meterRegistry)
        Gauge.builder("payment_response_executor_queue_size", responseExecutor) { it.queue.size.toDouble() }
            .tags("service", serviceName, "accountName", accountName)
            .register(meterRegistry)
        Gauge.builder("payment_pending_payments", pendingPayments) { it.get().toDouble() }
            .tags("service", serviceName, "accountName", accountName)
            .register(meterRegistry)
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, 1)
    }

    private fun performPaymentAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attempt: Int,
    ) {
        var dispatchPermit: SlidingWindowRateLimiter.Permit? = null
        var slotAcquired = false
        var submitted = false
        val transactionId = UUID.randomUUID()
        val burstMode = deadline - paymentStartedAt >= burstDeadlineMillis
        val shortMode = deadline - paymentStartedAt <= shortDeadlineMillis
        val processingReserve = when {
            burstMode -> burstProviderTailMillis
            shortMode -> shortProviderTailMillis
            else -> providerTailMillis
        }
        val latestSubmissionAt = deadline - processingReserve

        try {
            logger.trace("[$accountName] Submitting payment request for payment $paymentId")

            if (!highThroughputAsyncPath) {
                paymentESService.update(paymentId) {
                    it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
                }
            }

            logger.trace("[$accountName] Submit: $paymentId , txId: $transactionId")

            if (now() > latestSubmissionAt) {
                logger.warn("[$accountName] Skip before throttle, deadline would be missed. payment: $paymentId")
                recordProcessing(paymentId, transactionId, false, "Deadline exceeded before submit")
                return
            }

            if (burstMode || shortMode) {
                dispatchPermit = dispatchRateLimiter.reserveBlockingUntil(latestSubmissionAt)
                if (dispatchPermit == null) {
                    recordProcessing(paymentId, transactionId, false, "Deadline exceeded waiting for rate permit")
                    return
                }
            } else {
                if (!rateLimiter.reserveBlockingUntil(latestSubmissionAt)) {
                    recordProcessing(paymentId, transactionId, false, "Deadline exceeded waiting for rate permit")
                    return
                }
            }

            if (!window.tryAcquire(latestSubmissionAt - now())) {
                recordProcessing(paymentId, transactionId, false, "Deadline exceeded waiting for concurrent request slot")
                return
            }
            slotAcquired = true

            if (now() > latestSubmissionAt) {
                recordProcessing(paymentId, transactionId, false, "Deadline exceeded before HTTP submit")
                return
            }

            val requestStartedAt = now()
            val callTimeoutMillis = minOf(clientTimeoutMillis, deadline - requestStartedAt)
            if (callTimeoutMillis <= 0) {
                recordProcessing(paymentId, transactionId, false, "Deadline exceeded before HTTP call")
                return
            }
            val request = HttpRequest.newBuilder()
                .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=${Duration.ofMillis(requestTimeoutMillis)}"))
                .timeout(Duration.ofMillis(callTimeoutMillis))
                .version(HttpClient.Version.HTTP_2)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()
            dispatchPermit?.markSubmitted()
            activeHttpCalls.incrementAndGet()
            val responseFuture = try {
                client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            } catch (e: Exception) {
                activeHttpCalls.decrementAndGet()
                throw e
            }
            responseFuture.whenComplete { response, failure ->
                if (failure == null) {
                    if (response.version() == HttpClient.Version.HTTP_2) http2ResponseCounter.increment()
                    else http1ResponseCounter.increment()
                    var retry = false
                    var result: ExternalSysResponse
                    try {
                        result = try {
                            mapper.readValue(response.body(), ExternalSysResponse::class.java)
                        } catch (e: Exception) {
                            logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}")
                            ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                        }

                        logger.trace("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${result.result}, message: ${result.message}")

                        retry = !result.result &&
                            (result.message == "Temporary error" || result.message == "Timeout" || response.statusCode() == 408 || response.statusCode() == 429 || response.statusCode() >= 500) &&
                            canRetry(attempt, paymentStartedAt, deadline)
                        if (result.message == "Timeout" || response.statusCode() == 408) timeoutCounter.increment()
                    } finally {
                        requestLatency.record((now() - requestStartedAt).toDouble())
                        window.release()
                        activeHttpCalls.decrementAndGet()
                    }
                    if (retry) {
                        submitResponseTask {
                            retry(paymentId, amount, paymentStartedAt, deadline, attempt)
                        }
                    } else if (highThroughputAsyncPath) {
                        recordProcessing(paymentId, transactionId, result.result, result.message)
                    } else {
                        submitResponseTask {
                            recordProcessing(paymentId, transactionId, result.result, result.message)
                        }
                    }
                } else {
                    val cause = (failure as? CompletionException)?.cause ?: failure
                    val retry = canRetry(attempt, paymentStartedAt, deadline)
                    var reason: String? = null
                    try {
                        if (cause is HttpTimeoutException) timeoutCounter.increment()
                        if (!retry) {
                            reason = if (cause is HttpTimeoutException) "Request timeout." else cause.message
                            logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", cause)
                        }
                    } finally {
                        requestLatency.record((now() - requestStartedAt).toDouble())
                        window.release()
                        activeHttpCalls.decrementAndGet()
                    }
                    if (retry) {
                        submitResponseTask {
                            retry(paymentId, amount, paymentStartedAt, deadline, attempt)
                        }
                    } else if (highThroughputAsyncPath) {
                        recordProcessing(paymentId, transactionId, false, reason)
                    } else {
                        submitResponseTask {
                            recordProcessing(paymentId, transactionId, false, reason)
                        }
                    }
                }
            }
            submitted = true
        } finally {
            dispatchPermit?.close()
            if (slotAcquired && !submitted) window.release()
        }
    }

    private fun retry(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, attempt: Int) {
        retryCounter.increment()
        performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, attempt + 1)
    }

    private fun canRetry(attempt: Int, paymentStartedAt: Long, deadline: Long): Boolean {
        val processingReserve = when {
            deadline - paymentStartedAt >= burstDeadlineMillis -> burstProviderTailMillis
            deadline - paymentStartedAt <= shortDeadlineMillis -> shortProviderTailMillis
            else -> providerTailMillis
        }
        return attempt < MAX_ATTEMPTS && now() <= deadline - processingReserve
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun usesHighThroughputAsyncPath() = highThroughputAsyncPath

    private fun submitResponseTask(task: () -> Unit) {
        try {
            responseExecutor.execute(task)
        } catch (e: RejectedExecutionException) {
            responseExecutorRejections.increment()
            failureCounter.increment()
            logger.error("[$accountName] Response executor queue is full", e)
        }
    }

    private fun recordProcessing(
        paymentId: UUID,
        transactionId: UUID,
        success: Boolean,
        reason: String?,
    ) {
        if (success) successCounter.increment() else failureCounter.increment()
        if (!highThroughputAsyncPath) {
            paymentESService.update(paymentId) {
                it.logProcessing(success, now(), transactionId, reason)
            }
        }
    }

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
