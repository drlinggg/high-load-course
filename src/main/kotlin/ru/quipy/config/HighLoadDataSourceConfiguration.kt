package ru.quipy.config

import com.zaxxer.hikari.HikariDataSource
import org.springframework.beans.factory.annotation.Value
import org.springframework.beans.factory.InitializingBean
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class HighLoadDataSourceConfiguration {

    @Bean
    fun highLoadDataSourceTuner(
        dataSource: HikariDataSource,
        @Value("\${spring.datasource.hikari.minimum-idle:16}") minimumIdle: Int,
        @Value("\${spring.datasource.hikari.maximum-pool-size:64}") maximumPoolSize: Int,
        @Value("\${spring.datasource.hikari.connection-timeout:30000}") connectionTimeout: Long,
        @Value("\${payment.accounts:acc-12}") paymentAccounts: String,
    ) = InitializingBean {
        if (paymentAccounts.split(',').map(String::trim) == listOf("acc-12")) {
            dataSource.maximumPoolSize = maximumPoolSize
            dataSource.minimumIdle = minimumIdle
            dataSource.connectionTimeout = connectionTimeout
        }
    }
}
