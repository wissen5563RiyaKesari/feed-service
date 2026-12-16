package com.meridian.sentinel.feed.validation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.OffsetDateTime;
import java.util.Optional;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.feed.store.Rejection;
import com.meridian.sentinel.feed.validation.StatefulRecordValidator.EventState;
import com.meridian.sentinel.feed.validation.StatefulRecordValidator.StateLookup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class StatefulRecordValidatorTest {
    private final StatefulRecordValidator validator = new StatefulRecordValidator();
    private final StateLookup state = mock(StateLookup.class);

    @Test
    void ignoresExistingCreateWithoutCheckingTheDirectory() {
        when(state.lockEvent("event-1")).thenReturn(Optional.of(event(false)));

        assertThat(validator.validate("M-SIGN", record("CREATE", "ownerUid"), state))
                .isEqualTo(new StatefulRecordValidator.Ignored("CREATE_EXISTING_IGNORED"));
        verify(state, never()).isKnownPerson("u12345");
    }

    @ParameterizedTest
    @CsvSource({"UPDATE", "CLOSE"})
    void rejectsUnknownUpdateOrCloseBeforeCheckingTheDirectory(String action) {
        when(state.lockEvent("event-1")).thenReturn(Optional.empty());

        assertThat(validator.validate("M-SIGN", record(action, "ownerUid"), state))
                .isEqualTo(rejected(Rejection.FailureClass.BUSINESS_RULE, "NO_OPEN_EVENT", "REJECT_BUSINESS_RULE"));
        verify(state, never()).isKnownPerson("u12345");
    }

    @Test
    void ignoresAnEqualTimestampEvenWhenTheEventIsClosed() {
        when(state.lockEvent("event-1")).thenReturn(Optional.of(event(true)));
        ObjectNode record = record("UPDATE", "ownerUid");
        ((ObjectNode) record.path("common")).put("lastModified", "2026-11-02T09:00:00+01:00");

        assertThat(validator.validate("M-SIGN", record, state))
                .isEqualTo(new StatefulRecordValidator.Ignored("STALE_IGNORED"));
        verify(state, never()).isKnownPerson("u12345");
    }

    @Test
    void rejectsANewerClosedEventBeforeCheckingTheDirectory() {
        when(state.lockEvent("event-1")).thenReturn(Optional.of(event(true)));

        assertThat(validator.validate("M-SIGN", record("UPDATE", "ownerUid"), state))
                .isEqualTo(rejected(Rejection.FailureClass.BUSINESS_RULE, "EVENT_CLOSED", "REJECT_BUSINESS_RULE"));
        verify(state, never()).isKnownPerson("u12345");
    }

    @ParameterizedTest
    @CsvSource({"M-SIGN,ownerUid", "M-ALERT,reviewerUid", "M-BREACH,strategyOwnerUid"})
    void returnsTheExactUnknownPersonReasonForEachModel(String model, String field) {
        when(state.lockEvent("event-1")).thenReturn(Optional.empty());
        when(state.isKnownPerson("u12345")).thenReturn(false);

        assertThat(validator.validate(model, record("CREATE", field), state))
                .isEqualTo(rejected(Rejection.FailureClass.REFERENTIAL, "UNKNOWN_UID:" + field, "REFERENTIAL_WAIT"));
    }

    @Test
    void allowsANewerOpenUpdateOnlyAfterTheOwnerIsFound() {
        when(state.lockEvent("event-1")).thenReturn(Optional.of(event(false)));
        when(state.isKnownPerson("u12345")).thenReturn(true);

        assertThat(validator.validate("M-SIGN", record("UPDATE", "ownerUid"), state))
                .isEqualTo(new StatefulRecordValidator.Continue());
        verify(state).lockEvent("event-1");
        verify(state).isKnownPerson("u12345");
    }

    @Test
    void allowsANewCreateWhenTheOwnerExists() {
        when(state.lockEvent("event-1")).thenReturn(Optional.empty());
        when(state.isKnownPerson("u12345")).thenReturn(true);

        assertThat(validator.validate("M-SIGN", record("CREATE", "ownerUid"), state))
                .isEqualTo(new StatefulRecordValidator.Continue());
    }

    @Test
    void ignoresAnOlderUpdateBeforeCheckingTheDirectory() {
        when(state.lockEvent("event-1")).thenReturn(Optional.of(event(false)));
        ObjectNode record = record("UPDATE", "ownerUid");
        ((ObjectNode) record.path("common")).put("lastModified", "2026-11-02T07:59:59Z");

        assertThat(validator.validate("M-SIGN", record, state))
                .isEqualTo(new StatefulRecordValidator.Ignored("STALE_IGNORED"));
        verify(state, never()).isKnownPerson("u12345");
    }

    @Test
    void propagatesLookupFailuresAndRejectsUnsupportedActions() {
        when(state.lockEvent("event-1")).thenThrow(new IllegalStateException("store unavailable"));
        assertThatThrownBy(() -> validator.validate("M-SIGN", record("CREATE", "ownerUid"), state))
                .isInstanceOf(IllegalStateException.class).hasMessage("store unavailable");
        assertThatThrownBy(() -> validator.validate("M-SIGN", record("DELETE", "ownerUid"), state))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("action");
    }

    private static EventState event(boolean closed) {
        return new EventState(OffsetDateTime.parse("2026-11-02T08:00:00Z"), closed);
    }

    private static ObjectNode record(String action, String ownerField) {
        ObjectNode record = JsonNodeFactory.instance.objectNode();
        ObjectNode common = record.putObject("common");
        common.put("eventKey", "event-1");
        common.put("action", action);
        common.put("lastModified", "2026-11-02T09:00:00Z");
        record.putObject("mandatory").put(ownerField, "u12345");
        return record;
    }

    private static StatefulRecordValidator.Rejected rejected(
            Rejection.FailureClass failureClass, String reason, String outcome) {
        return new StatefulRecordValidator.Rejected(new Rejection(failureClass, reason, outcome));
    }
}
