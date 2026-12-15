package rocks.frieler.kraftsql.bq.engine

import com.google.api.gax.retrying.RetrySettings
import com.google.cloud.bigquery.BigQuery
import com.google.cloud.bigquery.BigQueryOptions
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

/**
 * Factory to help obtain a [BigQuery] API client.
 */
object BigQueryClientFactory {
    /**
     * Creates a [BigQuery] API client configured from the environment:
     * - credentials: [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials)
     * - project: the default project of the Google Cloud client libraries, e.g. from the environment variable
     *   `GOOGLE_CLOUD_PROJECT` or the Application Default Credentials
     * - location (optional): the [location](https://cloud.google.com/about/locations) where queries are executed,
     *   from the environment variable `KRAFTSQL_BIGQUERY_LOCATION`; if not set, BigQuery's default location applies
     * - retries (optional): the [maximum number of retry attempts][RetrySettings.getMaxAttempts] for failed API calls,
     *   from the environment variable `KRAFTSQL_BIGQUERY_RETRIES_MAX_ATTEMPTS`, each delayed by 1 second; if not set,
     *   no retries will be attempted.
     */
    fun clientFromEnvironment(): BigQuery {
        val bqOptions = BigQueryOptions.newBuilder()
            .apply { System.getenv("KRAFTSQL_BIGQUERY_LOCATION")?.also { setLocation(it) } }
            .apply { System.getenv("KRAFTSQL_BIGQUERY_RETRIES_MAX_ATTEMPTS")?.also {
                setRetrySettings(RetrySettings.newBuilder()
                    .setMaxAttempts(it.toInt())
                    .setInitialRetryDelayDuration(1.seconds.toJavaDuration())
                    .setMaxRetryDelayDuration(1.seconds.toJavaDuration())
                    .build())
            }}
            .build()
        return bqOptions.service
    }
}
