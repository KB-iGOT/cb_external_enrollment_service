package com.igot.cb.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.producer.Producer;
import com.igot.cb.transactional.cassandrautils.CassandraOperation;
import com.igot.cb.util.CbServerProperties;
import com.igot.cb.util.Constants;
import com.igot.cb.util.TransformUtility;
import com.igot.cb.util.exceptions.CustomException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.support.Acknowledgment;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaConsumerLtiScoreTest {

    private static final String PROGRESS_TOPIC = "dev.enrollment.progress";
    private static final String CONTENT_ID = "ext_11415888305555865617";
    private static final String USER_ID = "836e2fb8-67df-4023-815a-28319535c381";
    private static final String PARTNER_ID = "569de43c-9381-4d05-9ced-1dbd0e290c9e";
    private static final String RECEIVED_AT = "2026-11-30T10:00:00.500Z";

    private final ObjectMapper mapper = new ObjectMapper();

    @Mock
    private CassandraOperation cassandraOperation;
    @Mock
    private TransformUtility transformUtility;
    @Mock
    private Producer producer;
    @Mock
    private CbServerProperties cbServerProperties;
    @Mock
    private Acknowledgment acknowledgment;

    private KafkaConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new KafkaConsumer(cassandraOperation, producer, cbServerProperties, transformUtility, null, null, null, null);
    }

    private static String report(String contentId, String body) {
        return "{\"contentId\":" + contentId + ",\"body\":" + body + ",\"receivedAt\":\"" + RECEIVED_AT + "\"}";
    }

    private static String completedScore(String timestamp) {
        return "{\"timestamp\":" + timestamp + ",\"scoreGiven\":100.0,\"scoreMaximum\":100.0,"
                + "\"activityProgress\":\"Completed\",\"gradingProgress\":\"FullyGraded\",\"userId\":\"" + USER_ID + "\"}";
    }

    private void receive(String message) {
        consumer.receiveLtiScore(new ConsumerRecord<>("dev.lti.course.progress.report", 0, 7L, USER_ID, message), acknowledgment);
    }

    private void enrolmentIs(Object status, Object partnerId) {
        Map<String, Object> row = new HashMap<>();
        row.put(Constants.STATUS, status);
        row.put(Constants.PARTNER_ID_REQ, partnerId);
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(any(), any(), any(), any(), any()))
                .thenReturn(List.of(row));
    }

    private void courseIs(String json) throws Exception {
        when(transformUtility.callCiosContentReadAPi(CONTENT_ID)).thenReturn(mapper.readTree(json));
    }

    private JsonNode pushedProgressUpdate() {
        ArgumentCaptor<Object> pushed = ArgumentCaptor.forClass(Object.class);
        verify(producer).push(eq(PROGRESS_TOPIC), pushed.capture(), anyString());
        return mapper.valueToTree(pushed.getValue());
    }

    private void progressTopicIs() {
        when(cbServerProperties.getUserProgressUpdateTopic()).thenReturn(PROGRESS_TOPIC);
    }

    @Test
    void completedScoreOfAnEnrolledUser_isSentToTheProgressTopicInTheExistingFormat() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"contentId\":\"" + CONTENT_ID + "\",\"externalId\":\"8155898544602461691\"}");

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10+0000\"")));

        JsonNode update = pushedProgressUpdate();
        assertEquals(USER_ID, update.path("userid").asText());
        assertEquals("8155898544602461691", update.path("courseid").asText());
        assertEquals("2026-11-25T17:22:10.000Z", update.path("completedon").asText());
        assertEquals(PARTNER_ID, update.path("partnerId").asText());
        verify(producer).push(eq(PROGRESS_TOPIC), any(), eq(USER_ID));
        verify(acknowledgment).acknowledge();
    }

    @Test
    void numericExternalId_isSentAsText() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"externalId\":8155898544602461691}");

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")));

        assertTrue(pushedProgressUpdate().path("courseid").isTextual());
    }

    @Test
    void enrolmentIsLookedUpByUserAndContentId_withTheDomainOfTheUserIdCutOff() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"externalId\":\"EXT\"}");
        String score = completedScore("\"2026-11-25T17:22:10Z\"").replace(USER_ID, "user-1@igot.gov.in");

        receive(report("\"" + CONTENT_ID + "\"", score));

        ArgumentCaptor<Map<String, Object>> properties = ArgumentCaptor.forClass(Map.class);
        verify(cassandraOperation).getRecordsByPropertiesWithoutFiltering(eq(Constants.KEYSPACE_SUNBIRD_COURSES),
                eq(Constants.TABLE_USER_EXTERNAL_ENROLMENTS), properties.capture(), isNull(), eq(1));
        assertEquals(Map.of(Constants.USER_ID, "user-1", Constants.COURSE_ID, CONTENT_ID), properties.getValue());
        assertEquals("user-1", pushedProgressUpdate().path("userid").asText());
    }

    @Test
    void activityProgressIsMatchedIgnoringCase() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"externalId\":\"EXT\"}");

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"").replace("Completed", "COMPLETED")));

        verify(producer).push(eq(PROGRESS_TOPIC), any(), anyString());
    }

    @Test
    void unreadableTimestamp_fallsBackToTheTimeTheReportWasReceived() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"externalId\":\"EXT\"}");

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"yesterday\"")));

        assertEquals("2026-11-30T10:00:00.500Z", pushedProgressUpdate().path("completedon").asText());
    }

    @Test
    void missingTimestamp_fallsBackToTheTimeTheReportWasReceived() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"externalId\":\"EXT\"}");
        String score = "{\"activityProgress\":\"Completed\",\"userId\":\"" + USER_ID + "\"}";

        receive(report("\"" + CONTENT_ID + "\"", score));

        assertEquals("2026-11-30T10:00:00.500Z", pushedProgressUpdate().path("completedon").asText());
    }

    @Test
    void partnerIdMissingInTheEnrolment_comesFromTheCourse() throws Exception {
        progressTopicIs();
        enrolmentIs(0, null);
        courseIs("{\"externalId\":\"EXT\",\"contentPartner\":{\"id\":\"" + PARTNER_ID + "\"}}");

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")));

        assertEquals(PARTNER_ID, pushedProgressUpdate().path("partnerId").asText());
    }

    @Test
    void partnerIdMissingEverywhere_isRejected() throws Exception {
        enrolmentIs(0, null);
        courseIs("{\"externalId\":\"EXT\"}");

        assertRejected(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")),
                Constants.LTI_PARTNER_ID_MISSING);
    }

    @Test
    void courseWithoutExternalId_isRejected() throws Exception {
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"contentId\":\"" + CONTENT_ID + "\"}");

        assertRejected(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")),
                Constants.LTI_COURSE_EXTERNAL_ID_MISSING);
    }

    @Test
    void courseReadReturningNothing_isRejectedAsHavingNoExternalId() {
        enrolmentIs(0, PARTNER_ID);
        when(transformUtility.callCiosContentReadAPi(CONTENT_ID)).thenReturn(null);

        assertRejected(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")),
                Constants.LTI_COURSE_EXTERNAL_ID_MISSING);
        verifyNoInteractions(producer);
    }

    @ParameterizedTest
    @ValueSource(strings = {"InProgress", "Started", "Initialized", "Submitted"})
    void scoreThatIsNotCompleted_isAcknowledgedAndNothingIsLookedUpOrSent(String activityProgress) {
        String score = "{\"activityProgress\":\"" + activityProgress + "\",\"userId\":\"" + USER_ID + "\"}";
        receive(report("\"" + CONTENT_ID + "\"", score));

        verify(acknowledgment).acknowledge();
        verifyNoInteractions(cassandraOperation, transformUtility, producer);
    }

    @Test
    void alreadyCompletedCourse_isAcknowledgedAndNotSentAgain() {
        enrolmentIs(2, PARTNER_ID);

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")));

        verify(acknowledgment).acknowledge();
        verifyNoInteractions(transformUtility, producer);
    }

    @Test
    void userThatIsNotEnrolled_isRejected() {
        when(cassandraOperation.getRecordsByPropertiesWithoutFiltering(any(), any(), any(), any(), any()))
                .thenReturn(List.of());

        assertRejected(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")),
                Constants.LTI_USER_NOT_ENROLLED.formatted(USER_ID, CONTENT_ID));
        verifyNoInteractions(transformUtility, producer);
    }

    @Test
    void courseThatCannotBeRead_isNotARejection_soThatItIsRetried() {
        enrolmentIs(0, PARTNER_ID);
        when(transformUtility.callCiosContentReadAPi(CONTENT_ID))
                .thenThrow(new CustomException(Constants.ERROR, "down", HttpStatus.INTERNAL_SERVER_ERROR));

        String message = report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\""));

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> receive(message));

        assertEquals(Constants.LTI_COURSE_UNREADABLE, thrown.getMessage());
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(producer);
    }

    @Test
    void failureToPublish_isNotSwallowed_andIsNotAcknowledged() throws Exception {
        progressTopicIs();
        enrolmentIs(0, PARTNER_ID);
        courseIs("{\"externalId\":\"EXT\"}");
        doThrow(new IllegalStateException("kafka down")).when(producer).push(any(), any(), any());

        String message = report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\""));

        assertThrows(IllegalStateException.class, () -> receive(message));

        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    void messageThatIsNotJson_isRejected() {
        assertRejected("not json at all", Constants.LTI_SCORE_NOT_A_JSON_OBJECT);
    }

    @Test
    void emptyMessage_isRejected() {
        assertRejected("", Constants.LTI_SCORE_NOT_A_JSON_OBJECT);
    }

    @Test
    void enrolmentWithoutAStatus_isTreatedAsNotCompleted() throws Exception {
        progressTopicIs();
        enrolmentIs(null, PARTNER_ID);
        courseIs("{\"externalId\":\"EXT\"}");

        receive(report("\"" + CONTENT_ID + "\"", completedScore("\"2026-11-25T17:22:10Z\"")));

        verify(producer).push(eq(PROGRESS_TOPIC), any(), anyString());
    }

    @Test
    void messageThatIsNotAnObject_isRejected() {
        assertRejected("[1,2]", Constants.LTI_SCORE_NOT_A_JSON_OBJECT);
    }

    @Test
    void missingContentId_isRejected() {
        assertRejected(report("null", completedScore("\"2026-11-25T17:22:10Z\"")),
                Constants.LTI_SCORE_MISSING_FIELD + Constants.CONTENT_ID);
    }

    @Test
    void missingBody_isRejected() {
        assertRejected(report("\"" + CONTENT_ID + "\"", "null"),
                Constants.LTI_SCORE_MISSING_FIELD + Constants.LTI_SCORE_USER_ID);
    }

    @Test
    void missingUserId_isRejected() {
        assertRejected(report("\"" + CONTENT_ID + "\"", "{\"activityProgress\":\"Completed\"}"),
                Constants.LTI_SCORE_MISSING_FIELD + Constants.LTI_SCORE_USER_ID);
    }

    @Test
    void missingActivityProgress_isRejected() {
        assertRejected(report("\"" + CONTENT_ID + "\"", "{\"userId\":\"" + USER_ID + "\"}"),
                Constants.LTI_SCORE_MISSING_FIELD + Constants.LTI_SCORE_ACTIVITY_PROGRESS);
    }

    @Test
    void rejection_isABadRequest_andIsNeitherAcknowledgedNorSent() {
        CustomException rejection = assertRejected("not json at all", Constants.LTI_SCORE_NOT_A_JSON_OBJECT);

        assertEquals(HttpStatus.BAD_REQUEST, rejection.getHttpStatusCode());
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(producer);
    }

    private CustomException assertRejected(String message, String reason) {
        CustomException rejection = assertThrows(CustomException.class, () -> receive(message));
        assertEquals(reason, rejection.getMessage());
        return rejection;
    }
}
