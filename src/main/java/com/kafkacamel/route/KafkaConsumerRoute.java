package com.kafkacamel.route;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * App-layer Kafka consumer auxiliary routes.
 *
 * <p>The primary consumer logic lives in
 * {@link com.kafkacamel.middleware.route.MessageProcessingRoute}. This class
 * provides two supporting routes:
 *
 * <ul>
 *   <li><b>app-dlq-bridge</b> – named entry-point that any app-layer component
 *       can call via {@code direct:dlq-handler} to forward a failing exchange to
 *       the central middleware DLQ handler ({@code direct:middleware-dlq}).</li>
 *   <li><b>app-dlq-noop-guard</b> – swallows any stray messages on the
 *       {@code seda:app-dlq-drop} channel so dead exchanges are never silently
 *       lost: they are logged at ERROR level before being discarded.</li>
 * </ul>
 */
@Component
@Slf4j
public class KafkaConsumerRoute extends RouteBuilder {

    @Override
    public void configure() {

        // ── DLQ bridge ───────────────────────────────────────────────────────
        // Called by any app-layer route that cannot recover an exchange.
        // Adds a structured log entry then hands off to the middleware DLQ
        // handler which persists the record and (optionally) raises a ServiceNow
        // incident.
        from("direct:dlq-handler")
            .routeId("app-dlq-bridge")
            .log(LoggingLevel.ERROR,
                 "App DLQ bridge: routing to middleware DLQ — messageId=${header.messageId}, "
                 + "reason=${header.error_reason}")
            .process(this::enrichDlqHeaders)
            .to("direct:middleware-dlq");

        // ── Safety net: log-and-drop for stray app-layer failures ───────────
        from("seda:app-dlq-drop")
            .routeId("app-dlq-drop-guard")
            .log(LoggingLevel.ERROR,
                 "App DLQ drop-guard: message discarded — messageId=${header.messageId}")
            .stop();
    }

    /** Ensures {@code error_reason} header is always present before hand-off. */
    private void enrichDlqHeaders(Exchange exchange) {
        if (exchange.getIn().getHeader("error_reason") == null) {
            Exception ex = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
            String reason = (ex != null) ? ex.getMessage() : "unspecified app-layer failure";
            exchange.getIn().setHeader("error_reason", reason);
        }
    }
}
