package com.igot.cb.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.enrollment.service.impl.EnrollmentServiceImpl;
import com.igot.cb.util.exceptions.CustomException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.mockito.ArgumentCaptor;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ConsumerConfigurationLtiScoreTest {

    private static class CapturingAppender extends AbstractAppender {
        private final List<LogEvent> events = new ArrayList<>();

        CapturingAppender() {
            super("lti-score-test", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }
    }

    private final CapturingAppender logs = new CapturingAppender();
    private Level originalLevel;
    private final ConsumerConfiguration configuration = new ConsumerConfiguration(mock(EnrollmentServiceImpl.class), new ObjectMapper());
    private final ConsumerRecord<String, String> record =
            new ConsumerRecord<>("dev.lti.course.progress.report", 2, 7L, "user-1", "{}");

    @BeforeEach
    void captureLogs() {
        logs.start();
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        context.getConfiguration().addAppender(logs);
        LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(ConsumerConfiguration.class.getName());
        originalLevel = loggerConfig.getLevel();
        loggerConfig.setLevel(Level.ALL);
        loggerConfig.addAppender(logs, Level.ALL, null);
        context.updateLoggers();
    }

    @AfterEach
    void releaseLogs() {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(ConsumerConfiguration.class.getName());
        loggerConfig.removeAppender(logs.getName());
        loggerConfig.setLevel(originalLevel);
        context.updateLoggers();
        logs.stop();
    }

    @Test
    void retry_isLoggedWithTheLocationTheAttemptAndTheRealReason() {
        configuration.logLtiScoreRetry(record, new RuntimeException("wrapper", new IllegalStateException("cios down")), 2);

        LogEvent event = logs.events.get(0);
        assertEquals(Level.WARN, event.getLevel());
        assertEquals("LTI score report at topic dev.lti.course.progress.report, partition 2, offset 7 failed on attempt 2, will retry: cios down",
                event.getMessage().getFormattedMessage());
    }

    @Test
    void rejection_isLoggedWithTheReasonOnly() {
        configuration.logLtiScoreSentToFailedTopic(record, new RuntimeException("wrapper",
                new CustomException("ERROR", "missing field", HttpStatus.BAD_REQUEST)), "failed.topic");

        LogEvent event = logs.events.get(0);
        assertEquals(Level.ERROR, event.getLevel());
        assertEquals("LTI score report at topic dev.lti.course.progress.report, partition 2, offset 7 was rejected and sent to failed.topic: missing field",
                event.getMessage().getFormattedMessage());
        assertNull(event.getThrown());
    }

    @Test
    void failureAfterRetries_isLoggedWithTheStackTrace() {
        configuration.logLtiScoreSentToFailedTopic(record, new IllegalStateException("cios down"), "failed.topic");

        LogEvent event = logs.events.get(0);
        assertEquals(Level.ERROR, event.getLevel());
        assertEquals("LTI score report at topic dev.lti.course.progress.report, partition 2, offset 7 could not be processed even after retrying and was sent to failed.topic",
                event.getMessage().getFormattedMessage());
        assertEquals("cios down", event.getThrown().getMessage());
    }

    @SuppressWarnings("unchecked")
    @Test
    void ltiScoreFactory_acknowledgesManually_soThatARecoveredReportCanBeCommitted() {
        ConsumerConfiguration configuration = new ConsumerConfiguration(mock(EnrollmentServiceImpl.class), new ObjectMapper());
        ReflectionTestUtils.setField(configuration, "kafkabootstrapAddress", "localhost:9092");
        ReflectionTestUtils.setField(configuration, "kafkaOffsetResetValue", "latest");
        ReflectionTestUtils.setField(configuration, "kafkaMaxPollInterval", 15000);
        ReflectionTestUtils.setField(configuration, "kafkaMaxPollRecords", 100);

        ConcurrentKafkaListenerContainerFactory<String, String> factory = assertInstanceOf(
                ConcurrentKafkaListenerContainerFactory.class,
                configuration.ltiScoreListenerContainerFactory(mock(KafkaTemplate.class), "dev.lti.course.progress.report.failure"));

        assertEquals(ContainerProperties.AckMode.MANUAL_IMMEDIATE, factory.getContainerProperties().getAckMode());
    }

    @SuppressWarnings("unchecked")
    @Test
    void rejectedReport_isNotRetried_andIsSentToTheFailedTopic() {
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerConfiguration configuration = new ConsumerConfiguration(mock(EnrollmentServiceImpl.class), new ObjectMapper());
        DefaultErrorHandler errorHandler = configuration.buildLtiScoreErrorHandler(kafkaTemplate, "dev.lti.course.progress.report.failure");
        ConsumerRecord<String, String> record = new ConsumerRecord<>("dev.lti.course.progress.report", 0, 7L, "user-1", "{}");
        RuntimeException rejection = new RuntimeException("listener failed",
                new CustomException("ERROR", "missing field", HttpStatus.BAD_REQUEST));

        errorHandler.handleOne(rejection, record, mock(Consumer.class), mock(MessageListenerContainer.class));

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(sent.capture());
        assertEquals("dev.lti.course.progress.report.failure", sent.getValue().topic());
        assertEquals("{}", sent.getValue().value());
    }
}
