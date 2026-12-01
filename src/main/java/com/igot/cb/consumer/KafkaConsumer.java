package com.igot.cb.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.igot.cb.enrollment.service.impl.EnrollmentServiceImpl;
import com.igot.cb.enrollment.service.impl.ProviderLicenceAlertService;
import com.igot.cb.producer.Producer;
import com.igot.cb.util.CbServerProperties;
import com.igot.cb.util.ProgressDateNormaliser;
import com.igot.cb.util.TransformUtility;
import com.igot.cb.util.Constants;
import com.igot.cb.transactional.cassandrautils.CassandraOperation;
import com.igot.cb.transactional.cassandrautils.CounterIncrement;

import java.io.InputStream;


import com.igot.cb.util.cache.CacheService;
import com.igot.cb.util.cache.exceptions.EnrolmentException;
import com.igot.cb.util.dto.SBApiResponse;
import com.igot.cb.util.exceptions.CustomException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang.WordUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.http.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;

import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;

import org.springframework.core.io.*;


@Component
@Slf4j
@RequiredArgsConstructor
public class KafkaConsumer {
    private ObjectMapper mapper = new ObjectMapper();
    private final CassandraOperation cassandraOperation;
    private final Producer producer;
    private final CbServerProperties cbServerProperties;
    private final TransformUtility transformUtility;
    private final ResourceLoader resourceLoader;
    private final CacheService cacheService;
    private final EnrollmentServiceImpl enrollmentService;
    private final ProviderLicenceAlertService providerLicenceAlertService;



    // No longer published: the learner's USER_ENROLMENTS row is now incremented in the enrolment's
    // own counter batch (EnrollmentServiceImpl#updateEnrolmentCountersImmediately). Kept for this
    // release only, to drain events published before it.
    @KafkaListener(topics = "${spring.kafka.enrolment.counter.update.topic.name}", groupId = "${spring.kafka.enrolment.counter.update.consumer.group.id}")
    public void enrolmentCounterUpdateConsumer(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) {
        log.info("KafkaConsumer::enrolmentCounterUpdateConsumer:topic name: {} and recievedData: {}", data.topic(), data.value());
        Map<String, Object> event;
        String reqId;
        try {
            event = mapper.readValue(data.value(), new TypeReference<Map<String, Object>>() {});
            if (event == null) {
                throw new IllegalArgumentException("Null event after parsing enrolment counter update event: " + data.value());
            }
            String partnerId = (String) event.get(Constants.PARTNER_ID_REQ);
            String userId = (String) event.get(Constants.USER_ID);
            String courseType = (String) event.get(Constants.COURSE_TYPE_COL);
            reqId = (String) event.get(Constants.REQ_ID);
            if (StringUtils.isBlank(partnerId) || StringUtils.isBlank(userId) || StringUtils.isBlank(courseType) || StringUtils.isBlank(reqId)) {
                throw new IllegalArgumentException("Missing required fields in enrolment counter update event: " + data.value());
            }
        } catch (Exception e) {
            log.error("Failed to parse enrolment counter update event. Message received: " + data.value(), e);
            sendToFailureTopic(data, e);
            acknowledgment.acknowledge();
            return;
        }
        String dedupeKey = Constants.ENROLMENT_COUNTER_DEDUPE_PREFIX + reqId;
        if (StringUtils.isNotBlank(cacheService.getCache(dedupeKey, cbServerProperties.getRedisIndex()))) {
            log.info("Enrolment counter update event {} already processed, skipping", reqId);
            acknowledgment.acknowledge();
            return;
        }
        try {
            updateEnrolmentCounters(event);
        } catch (Exception e) {
            log.error("Failed to update enrolment counters. Message received: " + data.value(), e);
            // Do not acknowledge so the offset is not committed and Kafka redelivers this record for retry.
            return;
        }

        // Only claim the reqId once the Cassandra batch has actually succeeded - claiming it
        // earlier could mark a never-applied event as done if the write later failed.
        if (dedupeKey != null) {
            cacheService.putCache(dedupeKey, cbServerProperties.getRedisIndex(), Boolean.TRUE, cbServerProperties.getDedupeTtlSeconds());
        }
        acknowledgment.acknowledge();
    }

    // A payload that can never be parsed would just retry forever if left un-acked, so it's
    // preserved here (best-effort - a failure to publish this must never block the ack below)
    // instead of silently dropped, then acknowledged off the main topic.
    private void sendToFailureTopic(ConsumerRecord<String, String> data, Exception e) {
        try {
            Map<String, Object> failureEvent = new HashMap<>();
            failureEvent.put("originalTopic", data.topic());
            failureEvent.put("originalPartition", data.partition());
            failureEvent.put("originalOffset", data.offset());
            failureEvent.put("payload", data.value());
            failureEvent.put("error", e.getMessage());
            producer.push(cbServerProperties.getEnrolmentCounterUpdateFailureTopic(), failureEvent);
        } catch (Exception pushException) {
            log.error("Failed to publish enrolment counter update event to failure topic. Message received: " + data.value(), pushException);
        }
    }

    // All counter rows touched by one event are written as a single Cassandra counter batch
    // (see CassandraOperation#incrementCounters), so they are applied together - never TOTAL
    // committed while USER/COURSE fail, or vice versa. A batch failure throws, is never
    // acknowledged, and Kafka redelivers the record so the whole event is retried as a unit.
    public void updateEnrolmentCounters(Map<String, Object> event) {
        String partnerId = (String) event.get(Constants.PARTNER_ID_REQ);
        String userId = (String) event.get(Constants.USER_ID);
        String courseType = (String) event.get(Constants.COURSE_TYPE_COL);

        if (Constants.COURSE_TYPE_FREE.equalsIgnoreCase(courseType)) {
            return;
        }
        cassandraOperation.incrementCounters(
                Constants.KEYSPACE_SUNBIRD_COURSES,
                Constants.TABLE_USER_EXTERNAL_ENROLMENTS_COUNTER,
                List.of(new CounterIncrement(
                        counterKey(partnerId, Constants.SCOPE_TYPE_USER_ENROLMENTS, userId, courseType),
                        Map.of(Constants.COUNTER_VALUE, 1L)))
        );

        invalidateCounterCache(partnerId, Constants.SCOPE_TYPE_USER_ENROLMENTS, userId, courseType);
    }

    // Keeps the read-through cache in EnrollmentServiceImpl#getCounterValue from serving a
    // stale count after this consumer increments the underlying Cassandra row.
    private void invalidateCounterCache(String partnerId, String scopeType, String scopeId, String courseType) {
        String cacheKey = Constants.ENROLMENT_COUNTER_CACHE_PREFIX + partnerId + "_" + scopeType + "_" + scopeId + "_" + courseType;
        cacheService.deleteCache(cacheKey, cbServerProperties.getRedisIndex());
    }

    private Map<String, Object> counterKey(String partnerId, String scopeType, String scopeId, String courseType) {
        Map<String, Object> key = new HashMap<>();
        key.put(Constants.PARTNER_ID_REQ, partnerId);
        key.put(Constants.SCOPE_TYPE, scopeType);
        key.put(Constants.SCOPE_ID, scopeId);
        key.put(Constants.COURSE_TYPE_COL, courseType);
        return key;
    }

    @KafkaListener(topics = "${spring.kafka.cornell.topic.name}", groupId = "${spring.kafka.consumer.group.id}")
    public void enrollUpdateConsumer(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) {
        log.info("KafkaConsumer::enrollUpdateConsumer:topic name: {} and recievedData: {}", data.topic(), data.value());
        try {
            ZoneId zoneId = ZoneId.of("UTC");
            Instant instant = LocalDateTime.now().atZone(zoneId).toInstant();
            Map<String, Object> userCourseEnrollMap = mapper.readValue(data.value(), HashMap.class);
            if (userCourseEnrollMap.containsKey(Constants.USER_ID) && userCourseEnrollMap.get(Constants.USER_ID) instanceof String && userCourseEnrollMap.containsKey(Constants.COURSE_ID) && userCourseEnrollMap.get(Constants.COURSE_ID) instanceof String) {
                String courseId = "";
                String partnerId = userCourseEnrollMap.get("partnerId").toString();
                String extCourseId = userCourseEnrollMap.get("courseid").toString();
                JsonNode result = transformUtility.callCiosReadAPi(extCourseId, partnerId);
                log.debug("got result from cios read api");
                JsonNode contentNode = result.path("content");
                if (!contentNode.isMissingNode() && !contentNode.isNull()) {
                    courseId = contentNode.get("contentId").asText();
                }
                log.debug("KafkaConsumer :: enrollUpdateConsumer ::courseId from cios api {} userid {}", courseId, userCourseEnrollMap.get(Constants.USER_ID));
                String[] parts = ((String) userCourseEnrollMap.get(Constants.USER_ID)).split("@");
                userCourseEnrollMap.put(Constants.USER_ID, parts[0]);
                Map<String, Object> propertyMap = new HashMap<>();
                String userId = ((String) userCourseEnrollMap.get(Constants.USER_ID));
                propertyMap.put(Constants.USER_ID, userId);
                propertyMap.put(Constants.COURSE_ID, courseId);
                List<Map<String, Object>> listOfMasterData = cassandraOperation.getRecordsByPropertiesWithoutFiltering(Constants.KEYSPACE_SUNBIRD_COURSES, Constants.TABLE_USER_EXTERNAL_ENROLMENTS, propertyMap, null, 1);
                if (!CollectionUtils.isEmpty(listOfMasterData)) {
                    Map<String, Object> enrolledData = listOfMasterData.get(0);
                    Object statusValue = enrolledData.get(Constants.STATUS);
                    boolean alreadyCompleted = statusValue instanceof Number number
                            && number.intValue() == 2;
                    if (alreadyCompleted) {
                        log.info("User {} has already completed the course {}. No update needed.", userId, courseId);
                        acknowledgment.acknowledge();
                    } else {
                        Map<String, Object> updatedMap = new HashMap<>();
                        updatedMap.put(Constants.PROGRESS, 100);
                        updatedMap.put(Constants.STATUS, 2);
                        updatedMap.put(Constants.COMPLETED_ON, convertToTimestamp((String) userCourseEnrollMap.get("completedon")));
                        updatedMap.put(Constants.COMPLETION_PERCENTAGE, 100);
                        updatedMap.put(Constants.UPDATED_ON, instant);
                        if (userCourseEnrollMap.get(Constants.ADDITIONAL_PROPERTIES) != null) {
                            updatedMap.put(Constants.ADDITIONAL_PROPERTIES, mapper.writeValueAsString(userCourseEnrollMap.get("additional_properties")));
                        } else {
                            updatedMap.put(Constants.ADDITIONAL_PROPERTIES, mapper.writeValueAsString(new HashMap<>()));
                        }
                        cassandraOperation.updateRecord(Constants.KEYSPACE_SUNBIRD_COURSES, Constants.TABLE_USER_EXTERNAL_ENROLMENTS, updatedMap, propertyMap);
                        cassandraOperation.incrementCounter(
                                Constants.KEYSPACE_SUNBIRD_COURSES,
                                Constants.TABLE_USER_EXTERNAL_ENROLMENTS_COUNTER,
                                counterKey(partnerId, Constants.SCOPE_TYPE_USER_ENROLMENTS, userId, Constants.COURSE_TYPE_PAID),
                                Map.of(Constants.COMPLETED_COUNT, 1L)
                        );
                        if (StringUtils.isNotBlank(userId)) {
                            String cacheKey = Constants.ENROLMENT_COUNTER_CACHE_PREFIX + partnerId + "_" + Constants.SCOPE_TYPE_USER_ENROLMENTS + "_" + userId + "_" + Constants.COURSE_TYPE_PAID + "_" + Constants.ACTIVE_COUNT;
                            cacheService.deleteCache(cacheKey, cbServerProperties.getRedisIndex());
                        }
                        sendUpdatedRecordDataToKafkaToGenerateCertificate(userCourseEnrollMap, result);
                        acknowledgment.acknowledge();
                    }
                } else {
                    log.info("User {} is not enrolled in course {}.", userId, courseId);
                }
            } else {
                log.error("Unable to get userid and courseid from kafka consumer");
            }

        } catch (Exception e) {
            log.error("Failed to read enroll Request. Message received : " + data.value(), e);
        }
    }

    @KafkaListener(topics = "${user.progress.send.from.partner.topic.name}", groupId = "${user.progress.send.from.partner.consumer.group.id}")
    public void receiveProgressUpdateFromPartner(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) {
        log.info("KafkaConsumer::receiveProgressUpdateFromPartner:topic name: {} and recievedData: {}", data.topic(), data.value());
        try {
            JsonNode jsonNode = mapper.readTree(data.value());
            JsonNode partnerReadApiResponse = transformUtility.callContentPartnerReadByPartnerCodeApi(jsonNode.get("partnerCode").asText());
            if (!partnerReadApiResponse.path(Constants.TRANSFORM_PROGRESS_JSON).isMissingNode()) {
                String partnerid = partnerReadApiResponse.get("id").asText();
                List<Object> contentJson = mapper.convertValue(partnerReadApiResponse.path(Constants.TRANSFORM_PROGRESS_JSON), new TypeReference<List<Object>>() {
                });
                JsonNode transformData = transformUtility.transformData(jsonNode, contentJson);
                ((ObjectNode) transformData).put(Constants.PARTNER_ID, partnerid);
                JsonNode additionalProps = jsonNode.path("additionalProperties");
                if (!additionalProps.isMissingNode() && !additionalProps.isNull()) {
                    ((ObjectNode) transformData).set("additional_properties", additionalProps);
                }
                producer.push(cbServerProperties.getUserProgressUpdateTopic(), transformData);
                acknowledgment.acknowledge();
            } else {
                log.error("Partner Transform progress json is missing in content partner db, please update");
            }
        } catch (Exception e) {
            log.error("Failed to read enroll Request. Message received : " + data.value(), e);
        }
    }

    /**
     * Processes the score reports that LTI tools send to the cios API. The API queues each report as it arrived; here
     * it is validated, matched to the learner's enrolment and, when the learner has completed the course, turned into
     * the record {@link #enrollUpdateConsumer} already understands.
     * <p>
     * A report that can never be processed (malformed, learner not enrolled) is rejected with a {@link CustomException}
     * and goes straight to the failed topic. Any other failure is retried and, when the retries run out, also goes to
     * the failed topic (see {@code ConsumerConfiguration#ltiScoreListenerContainerFactory}), so no report is lost.
     */
    @KafkaListener(topics = "${lti.course.progress.report.topic.name}",
            groupId = "${lti.course.progress.report.consumer.group.id}",
            containerFactory = "ltiScoreListenerContainerFactory")
    public void receiveLtiScore(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) {
        log.info("KafkaConsumer::receiveLtiScore: topic {}, partition {}, offset {}",
                data.topic(), data.partition(), data.offset());
        processLtiScore(data.value());
        acknowledgment.acknowledge();
    }

    private void processLtiScore(String message) {
        JsonNode scoreReport = readLtiScoreReport(message);
        String contentId = requiredLtiScoreText(scoreReport, Constants.CONTENT_ID);
        JsonNode score = scoreReport.path(Constants.LTI_SCORE_BODY);
        String userId = StringUtils.substringBefore(requiredLtiScoreText(score, Constants.LTI_SCORE_USER_ID),
                Constants.USER_ID_DOMAIN_SEPARATOR);
        if (!Constants.LTI_ACTIVITY_COMPLETED.equalsIgnoreCase(requiredLtiScoreText(score, Constants.LTI_SCORE_ACTIVITY_PROGRESS))) {
            log.info("KafkaConsumer::processLtiScore: the user {} has not completed the course {} yet, nothing to record",
                    userId, contentId);
            return;
        }
        Map<String, Object> enrolment = readLtiEnrolment(userId, contentId);
        if (isEnrolmentCompleted(enrolment)) {
            log.info("KafkaConsumer::processLtiScore: the user {} has already completed the course {}, nothing to record again",
                    userId, contentId);
            return;
        }
        ObjectNode progressUpdate = buildLtiProgressUpdate(userId, score, scoreReport, enrolment, readLtiCourse(contentId));
        producer.push(cbServerProperties.getUserProgressUpdateTopic(), progressUpdate, userId);
        log.info("KafkaConsumer::processLtiScore: the completion of the course {} by the user {} was sent to topic {}",
                contentId, userId, cbServerProperties.getUserProgressUpdateTopic());
    }

    private JsonNode readLtiScoreReport(String message) {
        try {
            JsonNode scoreReport = mapper.readTree(message);
            if (scoreReport == null || !scoreReport.isObject()) {
                throw ltiScoreRejected(Constants.LTI_SCORE_NOT_A_JSON_OBJECT);
            }
            return scoreReport;
        } catch (JsonProcessingException e) {
            throw ltiScoreRejected(Constants.LTI_SCORE_NOT_A_JSON_OBJECT);
        }
    }

    private String requiredLtiScoreText(JsonNode node, String field) {
        JsonNode value = node.path(field);
        String text = value.isValueNode() && !value.isNull() ? value.asText() : "";
        if (StringUtils.isBlank(text)) {
            throw ltiScoreRejected(Constants.LTI_SCORE_MISSING_FIELD + field);
        }
        return text.trim();
    }

    private Map<String, Object> readLtiEnrolment(String userId, String contentId) {
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put(Constants.USER_ID, userId);
        propertyMap.put(Constants.COURSE_ID, contentId);
        return cassandraOperation.getRecordsByPropertiesWithoutFiltering(Constants.KEYSPACE_SUNBIRD_COURSES,
                        Constants.TABLE_USER_EXTERNAL_ENROLMENTS, propertyMap, null, 1)
                .stream().findFirst()
                .orElseThrow(() -> ltiScoreRejected(Constants.LTI_USER_NOT_ENROLLED.formatted(userId, contentId)));
    }

    private boolean isEnrolmentCompleted(Map<String, Object> enrolment) {
        return enrolment.get(Constants.STATUS) instanceof Number status
                && status.intValue() == Constants.LTI_ENROLMENT_COMPLETED_STATUS;
    }

    /** A failure to read the course may be temporary, so it is not a rejection and the report is retried. */
    private JsonNode readLtiCourse(String contentId) {
        try {
            return Objects.requireNonNullElse(transformUtility.callCiosContentReadAPi(contentId), MissingNode.getInstance());
        } catch (CustomException e) {
            throw new IllegalStateException(Constants.LTI_COURSE_UNREADABLE, e);
        }
    }

    /**
     * {@link #enrollUpdateConsumer} reads {@code courseid} as the partner's own course id and looks the course up
     * again with {@code partnerId}, so the course is identified here by its externalId, not by the iGOT contentId.
     */
    private ObjectNode buildLtiProgressUpdate(String userId, JsonNode score, JsonNode scoreReport,
                                              Map<String, Object> enrolment, JsonNode course) {
        String externalId = course.path(Constants.EXTERNAL_ID).asText("");
        if (StringUtils.isBlank(externalId)) {
            throw ltiScoreRejected(Constants.LTI_COURSE_EXTERNAL_ID_MISSING);
        }
        ObjectNode progressUpdate = mapper.createObjectNode();
        progressUpdate.put(Constants.USER_ID, userId);
        progressUpdate.put(Constants.COURSE_ID, externalId);
        progressUpdate.put(Constants.COMPLETED_ON, ProgressDateNormaliser.toIsoUtc(
                score.path(Constants.LTI_SCORE_TIMESTAMP).asText(null),
                scoreReport.path(Constants.LTI_SCORE_RECEIVED_AT).asText(null)));
        progressUpdate.put(Constants.PARTNER_ID, ltiPartnerIdOf(enrolment, course));
        return progressUpdate;
    }

    private String ltiPartnerIdOf(Map<String, Object> enrolment, JsonNode course) {
        String partnerId = Objects.toString(enrolment.get(Constants.PARTNER_ID_REQ), "");
        if (StringUtils.isBlank(partnerId)) {
            partnerId = course.path(Constants.CONTENT_PARTNER).path(Constants.ID).asText("");
        }
        if (StringUtils.isBlank(partnerId)) {
            throw ltiScoreRejected(Constants.LTI_PARTNER_ID_MISSING);
        }
        return partnerId;
    }

    /** Not logged here: the error handler logs the reason once, together with the topic, partition and offset. */
    private CustomException ltiScoreRejected(String reason) {
        return new CustomException(Constants.ERROR, reason, HttpStatus.BAD_REQUEST);
    }

    private void sendUpdatedRecordDataToKafkaToGenerateCertificate(Map<String, Object> userCourseEnrollMap, JsonNode result) {
        log.info("KafkaConsumer::sendUpdatedRecordDataToKafkaToGenerateCertificate:inside method");
        try {
            String courseId = "";
            String courseName = "";
            String contentPartnerName = "";
            String coursePosterImage = "";
            String partnerId = "";
            JsonNode contentNode = result.path("content");
            if (!contentNode.isMissingNode() && !contentNode.isNull()) {
                courseId = contentNode.get("contentId").asText();
                courseName = contentNode.path("name").asText(null);
                coursePosterImage = contentNode.path("appIcon").asText(null);
                JsonNode contentPartnerNode = contentNode.path("contentPartner");
                if (!contentPartnerNode.isMissingNode() && !contentPartnerNode.isNull()) {
                    contentPartnerName = contentPartnerNode.path("contentPartnerName").asText(null);
                    partnerId = contentPartnerNode.path("id").asText(null);
                }
            }
            JsonNode partnerApiResponse = transformUtility.callContentPartnerReadApi(partnerId);
            if (!partnerApiResponse.path(Constants.CERTIFICATE_TEMPLATE_URL).isMissingNode() && !partnerApiResponse.path(Constants.CERTIFICATE_TEMPLATE_URL).isNull()) {
                String svgTemplate = partnerApiResponse.get(Constants.CERTIFICATE_TEMPLATE_URL).asText();
                Resource resource = resourceLoader.getResource("classpath:certificateTemplate.json");
                InputStream inputStream = resource.getInputStream();
                JsonNode jsonNode = mapper.readTree(inputStream);
                Map<String, Object> certificateRequest = new HashMap<>();
                certificateRequest.put(Constants.USER_ID, userCourseEnrollMap.get(Constants.USER_ID));
                certificateRequest.put(Constants.COURSE_ID, courseId);
                certificateRequest.put(Constants.COMPLETION_DATE, userCourseEnrollMap.get("completedon"));
                certificateRequest.put(Constants.PROVIDER_NAME, contentPartnerName);
                certificateRequest.put(Constants.COURSE_NAME, courseName);
                certificateRequest.put(Constants.COURSE_POSTER_IMAGE, coursePosterImage);
                certificateRequest.put(Constants.RECIPIENT_NAME, readUserName(userCourseEnrollMap.get(Constants.USER_ID).toString()));
                certificateRequest.put(Constants.SVG_TEMPLATE, svgTemplate);
                replacePlaceholders(jsonNode, certificateRequest);
                producer.push(cbServerProperties.getCertificateTopic(), jsonNode);
                log.info("KafkaConsumer::enrollUpdateConsumer:updated");
            } else {
                throw new CustomException(Constants.ERROR, "Certificate JsonData not found in Content Partner Response", HttpStatus.INTERNAL_SERVER_ERROR);
            }

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private String readUserName(String userid) {
        List<String> fields = Arrays.asList("firstname", "lastname"); // Assuming user_id is the column name in your table
        Map<String, Object> propertyMap = new HashMap<>();
        propertyMap.put("id", userid);
        List<Map<String, Object>> userEnrollmentList = cassandraOperation.getRecordsByProperties(
                Constants.KEYSPACE_SUNBIRD,
                Constants.TABLE_USER,
                propertyMap,
                fields
        );
        Optional<Map<String, Object>> optionalUser = userEnrollmentList.stream().findFirst();
        if (optionalUser.isPresent()) {
            Map<String, Object> user = optionalUser.get();
            String firstname = (String) user.get("firstname");
            String lastname = (String) user.get("lastname");
            String fullname = firstname;
            if (lastname != null) {
                fullname = fullname + " " + lastname;
            }
            return fullname;
        }
        return null;
    }


    private static Instant convertToTimestamp(String dateString) {
        if (dateString == null || dateString.trim().isEmpty()) {
            return null;
        }
        try {
            return Instant.parse(dateString);
        } catch (DateTimeParseException e1) {
            try {
                DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
                LocalDateTime dateTime = LocalDateTime.parse(dateString, formatter);
                return dateTime.toInstant(ZoneOffset.UTC);
            } catch (DateTimeParseException e2) {
                e2.printStackTrace();
                return null;
            }
        }
    }

    private void replacePlaceholders(JsonNode jsonNode, Map<String, Object> certificateRequest) {
        log.debug("KafkaConsumer :: replacePlaceholders");
        if (jsonNode.isObject()) {
            ObjectNode objectNode = (ObjectNode) jsonNode;
            objectNode.fields().forEachRemaining(entry -> {
                JsonNode value = entry.getValue();
                if (value.isTextual()) {
                    String textValue = value.asText();
                    if (textValue.startsWith("${") && textValue.endsWith("}")) {
                        String placeholder = textValue.substring(2, textValue.length() - 1);
                        String replacement = getReplacementValue(placeholder, certificateRequest);
                        objectNode.put(entry.getKey(), replacement);
                    }
                } else if (value.isArray()) {
                    value.elements().forEachRemaining(element -> {
                        if (element.isObject()) {
                            replacePlaceholders(element, certificateRequest);
                        }
                    });
                } else {
                    replacePlaceholders(value, certificateRequest);
                }
            });
        }
    }

    private String getReplacementValue(String placeholder, Map<String, Object> certificateRequest) {
        log.debug("KafkaConsumer :: getReplacementValue");
        String value = WordUtils.wrap((String) certificateRequest.get(Constants.COURSE_NAME), cbServerProperties.getCertificateCharLength(), "\n", false);
        switch (placeholder) {
            case "user.id":
                return (String) certificateRequest.get(Constants.USER_ID);
            case "course.id":
                return (String) certificateRequest.get(Constants.COURSE_ID);
            case "today.date":
                return convertDateFormat((String) certificateRequest.get(Constants.COMPLETION_DATE));
            case "time.ms":
                return String.valueOf(System.currentTimeMillis());
            case "unique.id":
                return UUID.randomUUID().toString();
            case "course.name":
                int firstNewLineIndex = value.indexOf("\n");
                if (firstNewLineIndex != -1) {
                    return value.substring(0, firstNewLineIndex).trim();
                } else {
                    return value;
                }
            case "course.name.extended":
                int firstNewLineIndexExtended = value.indexOf("\n");
                if (firstNewLineIndexExtended != -1) {
                    String textAfterFirstNewLine = value.substring(firstNewLineIndexExtended + 1).trim();
                    String secondValue = WordUtils.wrap(textAfterFirstNewLine, cbServerProperties.getCertificateCharLength(), "\n", false);
                    int secondNewLineIndex = secondValue.indexOf("\n");
                    if (secondNewLineIndex != -1) {
                        return secondValue.substring(0, secondNewLineIndex).trim();
                    } else {
                        return secondValue;
                    }
                } else {
                    return "";
                }
            case "provider.name":
                return (String) certificateRequest.get(Constants.PROVIDER_NAME);
            case "user.name":
                return (String) certificateRequest.get(Constants.RECIPIENT_NAME);
            case "course.poster.image":
                return (String) certificateRequest.get(Constants.COURSE_POSTER_IMAGE);
            case "svgTemplate":
                return (String) certificateRequest.get(Constants.SVG_TEMPLATE);
            default:
                return "";
        }
    }

    private static String convertDateFormat(String originalDate) {
        Instant instant = Instant.parse(originalDate); // Parse ISO 8601 format
        ZonedDateTime zonedDateTime = instant.atZone(ZoneId.of("UTC"));
        DateTimeFormatter outputFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");
        return outputFormatter.format(zonedDateTime);
    }

    @KafkaListener(topics = "${spring.kafka.provider.licence.alert.topic.name}", groupId = "${spring.kafka.provider.licence.alert.consumer.group.id}")
    public void providerLicenceAlertConsumer(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) {
        log.info("KafkaConsumer::providerLicenceAlertConsumer:topic name: {} and recievedData: {}", data.topic(), data.value());
        try {
            Map<String, Object> event = mapper.readValue(data.value(), new TypeReference<Map<String, Object>>() {});
            providerLicenceAlertService.sendAlert(event);
        } catch (Exception e) {
            log.error("Failed to process provider licence alert event. Message received: " + data.value(), e);
        }
        acknowledgment.acknowledge();
    }

    @KafkaListener(topics = "${spring.kafka.user.paid.course.enrolment.topic.name}", groupId = "${spring.kafka.user.paid.course.enrolment.consumer.group.id}", containerFactory = "paidCourseKafkaListenerContainerFactory")
    public void validateAndEnrolPaidCourses(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) throws JsonProcessingException {
        try {
            log.info("KafkaConsumer::validateAndEnrolPaidCourses:topic name: {} and recievedData: {}", data.topic(), data.value());
            Map<String, Object> paidCourseEvent = mapper.readValue(data.value(), new TypeReference<>() {
            });
            SBApiResponse response = transformUtility.createDefaultResponse("");
            Map<String, Object> eventData = (Map<String, Object>) paidCourseEvent.get(Constants.DATA);
            String reqId = (String) eventData.get(Constants.REQ_ID);
            String dedupeKey = StringUtils.isNotBlank(reqId) ? Constants.PAID_COURSE_ENROLMENT_DEDUPE_PREFIX + reqId : null;
            if (dedupeKey != null && StringUtils.isNotBlank(cacheService.getCache(dedupeKey, cbServerProperties.getRedisIndex()))) {
                log.info("Paid course enrolment event {} already processed, skipping", reqId);
                acknowledgment.acknowledge();
                return;
            }
            String userId = (String) eventData.get(Constants.EVENT_USER_ID);
            String courseId = (String) eventData.get(Constants.CONTEXT_ID);
            String courseName = (String) eventData.get(Constants.COURSE_NAME);
            String providerName = (String) eventData.get(Constants.PROVIDER_NAME);
            Object coinsRaw = eventData.get(Constants.EVENT_COINS_REDEEMED);
            int karmaCoins = coinsRaw instanceof Number number ? number.intValue() : 0;
            if (enrollmentService.isUserEnrolled(response, userId, courseId)) {
                enrollmentService.markEnrolmentPending(userId, courseId, Constants.SUCCESS, courseName, karmaCoins);
                acknowledgment.acknowledge();
                return;
            }
            JsonNode contentResponse = transformUtility.callCiosContentReadAPi(courseId);
            String partnerId = contentResponse.path(Constants.CONTENT_PARTNER).path(Constants.ID).asText("");
            JsonNode providerResponse = transformUtility.callContentPartnerReadApi(partnerId);
            if (enrollmentService.validatePaidCourseEnrollment(userId, partnerId, courseId, contentResponse, providerResponse, response)) {
                String userGroupId = (String) response.getResult().get(Constants.USER_GROUP_ID);
                if (!enrollmentService.enrollUserInCourse(userId, courseId, partnerId, providerResponse.path(Constants.DATA), contentResponse, userGroupId)) {
                    enrollmentService.markEnrolmentPending(userId, courseId, Constants.FAILED, courseName, karmaCoins);
                    enrollmentService.triggerCoinsReaward(eventData, courseName, providerName, "Enrollment failed");
                } else {
                    log.info("User {} successfully enrolled in course {} and updating cache", userId, courseId);
                    enrollmentService.markEnrolmentPending(userId, courseId, Constants.SUCCESS, courseName, karmaCoins);
                }
            } else {
                enrollmentService.markEnrolmentPending(userId, courseId, Constants.FAILED, courseName, karmaCoins);
                enrollmentService.triggerCoinsReaward(eventData, courseName, providerName, response.getParams().getMsg());
            }
            if (dedupeKey != null) {
                cacheService.putCache(dedupeKey, cbServerProperties.getRedisIndex(), Boolean.TRUE, cbServerProperties.getDedupeTtlSeconds());
            }
            acknowledgment.acknowledge();
        } catch (Exception e){
            log.error("Failed to process paid course enrolment event. Message received: {}{}", data.value(), e);
            throw new EnrolmentException("Paid course enrolment event processing failed", e);
        }
    }

}
