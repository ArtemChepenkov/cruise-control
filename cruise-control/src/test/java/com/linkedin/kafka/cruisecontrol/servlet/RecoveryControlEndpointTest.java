/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.linkedin.kafka.cruisecontrol.servlet;

import com.codahale.metrics.MetricRegistry;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.linkedin.cruisecontrol.http.CruiseControlRequestContext;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlRequestHandler;
import com.linkedin.kafka.cruisecontrol.async.AsyncKafkaCruiseControl;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.RequestParameterWrapper;
import com.linkedin.kafka.cruisecontrol.executor.ExecutionTaskManager.CoordinatedTaskEvent;
import com.linkedin.kafka.cruisecontrol.executor.ExecutionTaskManager.CoordinatedTaskEvents;
import com.linkedin.kafka.cruisecontrol.executor.recovery.ConstraintState;
import com.linkedin.kafka.cruisecontrol.executor.recovery.ControlAction;
import com.linkedin.kafka.cruisecontrol.executor.recovery.ControlDecision;
import com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlState;
import com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel;
import com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedObservation;
import com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlOwnershipException;
import com.linkedin.kafka.cruisecontrol.servlet.handler.sync.RecoveryControlRequest;
import com.linkedin.kafka.cruisecontrol.servlet.parameters.RecoveryControlParameters;
import com.linkedin.kafka.cruisecontrol.servlet.response.ResponseUtils;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import org.easymock.Capture;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties;
import static com.linkedin.kafka.cruisecontrol.servlet.CruiseControlEndPoint.RECOVERY_CONTROL;
import static com.linkedin.kafka.cruisecontrol.servlet.KafkaCruiseControlServletUtils.KAFKA_CRUISE_CONTROL_HTTP_SERVLET_REQUEST_OBJECT_CONFIG;
import static com.linkedin.kafka.cruisecontrol.servlet.KafkaCruiseControlServletUtils.requestParameterFor;
import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.capture;
import static org.easymock.EasyMock.eq;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.mock;
import static org.easymock.EasyMock.newCapture;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.verify;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;


/** Tests registration and read-only HTTP routing for recovery status. */
public class RecoveryControlEndpointTest {
  private static final String PATH = "/kafkacruisecontrol/recovery_control";
  private final KafkaCruiseControlConfig _config = new KafkaCruiseControlConfig(getKafkaCruiseControlProperties());

  @Test
  public void testRecoveryControlRegisteredForGetOnly() {
    RequestParameterWrapper mapping = requestParameterFor(RECOVERY_CONTROL);
    assertEquals(RecoveryControlRequest.class, _config.getClass(mapping.requestClass()));
    assertEquals(RecoveryControlParameters.class, _config.getClass(mapping.parametersClass()));
    assertTrue(CruiseControlEndPoint.getEndpoints().contains(RECOVERY_CONTROL));
    assertFalse(CruiseControlEndPoint.postEndpoints().contains(RECOVERY_CONTROL));
  }

  @Test
  public void testDisabledStatusReportsNullExecutionId() throws IOException {
    String response = getStatus(null);
    JsonObject json = JsonParser.parseString(response).getAsJsonObject();
    assertFalse(json.get("enabled").getAsBoolean());
    assertTrue(json.get("executionId").isJsonNull());
    assertTrue(json.get("lastAction").isJsonNull());
    assertEquals("null", JsonParser.parseString(ResponseUtils.getJsonSchema(response)).getAsJsonObject()
        .getAsJsonObject("properties").getAsJsonObject("executionId").get("type").getAsString());
  }

  @Test
  public void testActiveStatusReturnsDecisionAndProgress() throws IOException {
    ControlDecision decision = new ControlDecision(ControlAction.INCREASE, 20971520, ConstraintState.SATISFIED,
                                                   "SLO_HEALTHY", List.of(), 1789020000000L, null);
    RecoveryControlState state = new RecoveryControlState(true, "run-001", 20971520, 104857600, 5242880,
                                                         decision, List.of("PROGRESS_ESTIMATED"));
    JsonObject json = JsonParser.parseString(getStatus(state)).getAsJsonObject();

    assertTrue(json.get("enabled").getAsBoolean());
    assertEquals("run-001", json.get("executionId").getAsString());
    assertEquals(20971520L, json.get("currentThrottleBytesPerSecond").getAsLong());
    assertEquals(104857600L, json.get("remainingBytes").getAsLong());
    assertEquals(5242880L, json.get("progressBytesPerSecond").getAsLong());
    assertEquals("INCREASE", json.get("lastAction").getAsString());
    assertEquals("SATISFIED", json.get("constraintState").getAsString());
    assertEquals("SLO_HEALTHY", json.get("reason").getAsString());
    assertEquals("PROGRESS_ESTIMATED", json.getAsJsonArray("warnings").get(0).getAsString());
    assertEquals(1789020000000L, json.get("decisionTimestampMs").getAsLong());
  }

  @Test
  public void testCoordinatedExtensionKeepsLegacyFieldsAndSerializesInstantExplicitly() throws IOException {
    var limits = new CoordinatedPolicyModel.Limits(1_048_576, 2);
    var barrier = new CoordinatedObservation.Barrier("load", "source", 7, 100, Instant.parse("2026-11-30T01:02:03Z"));
    var action = new CoordinatedPolicyModel.Action("run-v2", 1, 7, CoordinatedPolicyModel.Coordinate.RATE, limits, limits,
        "TRACKING_INCREASE", CoordinatedPolicyModel.ActionStatus.CONFIRMED, 0, 1L, 2L, null, Map.of(1, "CONFIRMED"));
    var effect = new CoordinatedPolicyModel.Effect(1, CoordinatedPolicyModel.Coordinate.CONCURRENCY, 7L, "USEFUL", 200, 100.0, "plan");
    var status = new CoordinatedPolicyModel.Status(2, "run-v2", CoordinatedPolicyModel.Phase.TRACKING,
        CoordinatedPolicyModel.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, action, null, List.of(), List.of(),
        barrier, "PROBE_USEFUL", List.of(effect));
    JsonObject json = JsonParser.parseString(getStatus(null, status, null, 200)).getAsJsonObject();
    assertFalse(json.get("enabled").getAsBoolean());
    assertTrue(json.get("currentThrottleBytesPerSecond").isJsonNull());
    JsonObject coordinated = json.getAsJsonObject("coordinatedControl");
    assertEquals(2, coordinated.get("schemaVersion").getAsInt());
    assertEquals("PROBE_USEFUL", coordinated.get("lastDecisionReason").getAsString());
    assertEquals("2026-11-30T01:02:03Z", coordinated.getAsJsonObject("observationBarrier").get("capturedAt").getAsString());
    assertTrue(coordinated.getAsJsonObject("lastAction").get("barrier").isJsonNull());
    assertEquals("USEFUL", coordinated.getAsJsonArray("effects").get(0).getAsJsonObject().get("outcome").getAsString());
  }

  @Test
  public void testOwnershipConflictMapsToHttp409WithExecutionIdentity() throws IOException {
    JsonObject json = JsonParser.parseString(getStatus(null, null, new RecoveryControlOwnershipException("owner-123"), 409)).getAsJsonObject();
    assertTrue(json.toString().contains("owner-123"));
  }

  @Test
  public void testOptionalApiCountersRemainScopedToCoordinatedStatus() throws IOException {
    var limits = new CoordinatedPolicyModel.Limits(1_048_576, 2);
    var counters = new CoordinatedPolicyModel.ConfigWrites(3, 10, 20, 1, 1, 0);
    var status = new CoordinatedPolicyModel.Status(2, "api-count-run", CoordinatedPolicyModel.Phase.STOPPED,
        CoordinatedPolicyModel.AdmissionState.WITHIN_LIMIT, limits, null, 0, 0, null, null, List.of(), List.of(),
        null, "USER_STOP", List.of(), counters);
    JsonObject json = JsonParser.parseString(getStatus(null, status, null, 200)).getAsJsonObject();
    assertFalse(json.has("configWrites"));
    assertFalse(json.get("enabled").getAsBoolean());
    JsonObject coordinated = json.getAsJsonObject("coordinatedControl");
    assertEquals("api-count-run", coordinated.get("executionId").getAsString());
    JsonObject actual = coordinated.getAsJsonObject("configWrites");
    assertEquals(3L, actual.get("invocationAttempts").getAsLong());
    assertEquals(10L, actual.get("resourceOperations").getAsLong());
    assertEquals(20L, actual.get("configOperations").getAsLong());
    assertEquals(1L, actual.get("synchronousFailures").getAsLong());
    assertEquals(1L, actual.get("asyncCompletedBatches").getAsLong());
    assertEquals(0L, actual.get("asyncFailedBatches").getAsLong());

    var old = new CoordinatedPolicyModel.Status(2, "old-run", CoordinatedPolicyModel.Phase.TRACKING,
        CoordinatedPolicyModel.AdmissionState.WITHIN_LIMIT, limits, limits, 0, 0, null, null, List.of(), List.of(),
        null, null, List.of());
    JsonObject oldJson = JsonParser.parseString(getStatus(null, old, null, 200)).getAsJsonObject();
    assertTrue(oldJson.getAsJsonObject("coordinatedControl").get("configWrites").isJsonNull());
  }

  @Test
  public void testAdmissionLedgerIsAnIndependentBoundedDiagnosticExtension() throws IOException {
    var event = new CoordinatedTaskEvent(
        0, 20, "ADMITTED", 7, "topic", 1, 0, List.of(1), 0, 1, 2, 1, 1);
    var ledger = new CoordinatedTaskEvents(
        1, "ledger-run", "ledger-run:coordinated", 1234, 0, 1, 0, false, false, List.of(event), 2, 1,
        new com.linkedin.kafka.cruisecontrol.executor.ExecutionTaskManager.CoordinatedStopMark(30, 1,
            com.linkedin.kafka.cruisecontrol.executor.ExecutionTaskManager.CoordinatedStopCause.USER_REQUEST));
    JsonObject json = JsonParser.parseString(getStatus(null, null, ledger, null, 200)).getAsJsonObject();
    JsonObject diagnostic = json.getAsJsonObject("coordinatedTaskEvents");
    assertTrue(json.get("coordinatedControl").isJsonNull());
    assertEquals("ledger-run", diagnostic.get("executionId").getAsString());
    assertEquals(1234, diagnostic.get("monotonicOriginNanos").getAsLong());
    assertFalse(diagnostic.get("finalized").getAsBoolean());
    assertEquals(1, diagnostic.get("schemaVersion").getAsInt());
    JsonObject mark = diagnostic.getAsJsonObject("stopMark");
    assertEquals(30, mark.get("elapsedNanos").getAsLong());
    assertEquals(1, mark.get("beforeSequence").getAsLong());
    assertEquals("USER_REQUEST", mark.get("cause").getAsString());
    assertEquals(2, diagnostic.get("currentManagerC").getAsInt());
    assertEquals(1, diagnostic.get("currentConfirmedAdmissionC").getAsInt());
    JsonObject actual = diagnostic.getAsJsonArray("events").get(0).getAsJsonObject();
    assertEquals("ADMITTED", actual.get("kind").getAsString());
    assertEquals(0, actual.get("activeBefore").getAsInt());
    assertEquals(1, actual.get("activeAfter").getAsInt());
    assertEquals(1, actual.get("effectiveAdmissionC").getAsInt());
  }

  private String getStatus(RecoveryControlState state) throws IOException {
    return getStatus(state, null, null, 200);
  }

  private String getStatus(RecoveryControlState state, CoordinatedPolicyModel.Status coordinated, RuntimeException failure, int code)
      throws IOException {
    return getStatus(state, coordinated, null, failure, code);
  }

  private String getStatus(RecoveryControlState state, CoordinatedPolicyModel.Status coordinated,
      CoordinatedTaskEvents ledger, RuntimeException failure, int code)
      throws IOException {
    AsyncKafkaCruiseControl cruiseControl = mock(AsyncKafkaCruiseControl.class);
    expect(cruiseControl.config()).andReturn(_config);
    cruiseControl.setUserTaskManagerInExecutor(anyObject());
    if (failure == null) {
      expect(cruiseControl.recoveryControlState()).andReturn(state);
      expect(cruiseControl.coordinatedRecoveryControlState()).andReturn(coordinated);
      expect(cruiseControl.coordinatedTaskEvents()).andReturn(ledger);
    } else {
      expect(cruiseControl.recoveryControlState()).andThrow(failure);
    }
    replay(cruiseControl);

    HttpServletRequest request = mock(HttpServletRequest.class);
    CruiseControlRequestContext context = mock(CruiseControlRequestContext.class);
    Map<String, String[]> parameters = Map.of("json", new String[]{"true"});
    expect(request.getSession()).andReturn(null);
    expect(request.getMethod()).andReturn("GET");
    expect(request.getPathInfo()).andReturn(PATH);
    expect(request.getParameterMap()).andReturn(parameters).anyTimes();
    expect(request.getParameter("json")).andReturn("true");
    expect(context.getMethod()).andReturn("GET").anyTimes();
    expect(context.getPathInfo()).andReturn(PATH).anyTimes();
    expect(context.getParameterMap()).andReturn(parameters).anyTimes();
    expect(context.getParameter("json")).andReturn("true").anyTimes();
    expect(context.getParameterConfigOverrides()).andReturn(
        Map.of(KAFKA_CRUISE_CONTROL_HTTP_SERVLET_REQUEST_OBJECT_CONFIG, request));
    Capture<String> body = newCapture();
    context.writeResponseToOutputStream(eq(code), eq(true), eq(false), capture(body));
    replay(request, context);

    KafkaCruiseControlRequestHandler handler = new KafkaCruiseControlRequestHandler(cruiseControl, new MetricRegistry());
    try {
      handler.doGetOrPost(context);
      assertTrue(handler.cruiseControlEndPoints().getAllUserTasks().isEmpty());
      verify(cruiseControl, request, context);
      return body.getValue();
    } finally {
      handler.destroy();
    }
  }
}
