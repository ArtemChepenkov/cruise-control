/*
 * Copyright 2026 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol.servlet.parameters;

import com.linkedin.cruisecontrol.http.CruiseControlRequestContext;
import com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedSettings;
import com.linkedin.kafka.cruisecontrol.servlet.UserRequestException;
import java.util.HashMap;
import java.util.Map;
import org.easymock.EasyMock;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;


public class CoordinatedRequestParametersTest {
  private static final String HASH = "9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586";

  @Test
  public void testBooleanOnlyRequestsKeepTheirLegacyMeaning() {
    assertNull(ParameterUtils.coordinatedExecutionRequest(context(Map.of())));
    assertNull(ParameterUtils.coordinatedExecutionRequest(context(Map.of("recovery_control", "true"))));
    assertNull(ParameterUtils.coordinatedExecutionRequest(context(Map.of("recovery_control", "false"))));
    assertNull(new RebalanceParameters().coordinatedExecutionRequest());
  }

  @Test
  public void testExplicitModesParseAsOneSessionAndHashBoundRequest() {
    for (String mode : new String[] {"COORDINATED", "COORDINATED_RATE_ONLY"}) {
      var request = ParameterUtils.coordinatedExecutionRequest(context(tuple(mode)));
      assertEquals(CoordinatedSettings.Mode.valueOf(mode), request.mode());
      assertEquals("load-session-1", request.loadSessionId());
      assertEquals(HASH, request.controlHash());
    }
    var upperCaseNames = new HashMap<String, String>();
    tuple("COORDINATED").forEach((key, value) -> upperCaseNames.put(key.toUpperCase(java.util.Locale.ROOT), value));
    assertEquals(CoordinatedSettings.Mode.COORDINATED,
        ParameterUtils.coordinatedExecutionRequest(context(upperCaseNames)).mode());
  }

  @Test
  public void testExplicitTupleRequiresEveryFieldAndTrueBoolean() {
    for (String missing : tuple("COORDINATED").keySet()) {
      var values = new HashMap<>(tuple("COORDINATED"));
      values.remove(missing);
      assertThrows(UserRequestException.class, () -> ParameterUtils.coordinatedExecutionRequest(context(values)));
    }
    for (String enabled : new String[] {"false", "not-a-boolean", ""}) {
      var values = new HashMap<>(tuple("COORDINATED"));
      values.put("recovery_control", enabled);
      assertThrows(UserRequestException.class, () -> ParameterUtils.coordinatedExecutionRequest(context(values)));
    }
  }

  @Test
  public void testRejectsUnsupportedModesBlankSessionsAndMalformedHashes() {
    for (String mode : new String[] {"FIXED", "STOCK", "LEGACY_AIMD", "coordinated", ""}) {
      assertThrows(UserRequestException.class, () -> ParameterUtils.coordinatedExecutionRequest(context(tuple(mode))));
    }
    for (String[] invalid : new String[][] {{"recovery_control_session", " "},
        {"recovery_control_config_sha256", HASH.toUpperCase(java.util.Locale.ROOT)},
        {"recovery_control_config_sha256", "abc"}}) {
      var values = new HashMap<>(tuple("COORDINATED"));
      values.put(invalid[0], invalid[1]);
      assertThrows(UserRequestException.class, () -> ParameterUtils.coordinatedExecutionRequest(context(values)));
    }
  }

  @Test
  public void testRejectsDuplicateExplicitFieldsInsteadOfChoosingAnArbitraryValue() {
    var values = new HashMap<>(tuple("COORDINATED"));
    values.put("RECOVERY_CONTROL_MODE", "COORDINATED_RATE_ONLY");
    assertThrows(UserRequestException.class, () -> ParameterUtils.coordinatedExecutionRequest(context(values)));
    Map<String, String[]> duplicateValues = new HashMap<>();
    tuple("COORDINATED").forEach((key, value) -> duplicateValues.put(key, new String[] {value}));
    duplicateValues.put("recovery_control_mode", new String[] {"COORDINATED", "COORDINATED_RATE_ONLY"});
    assertThrows(UserRequestException.class, () -> ParameterUtils.coordinatedExecutionRequest(contextWithParameters(duplicateValues)));
  }

  @Test
  public void testExplicitControlCannotStopAnExistingExecutionBeforeSourcePreflight() {
    var values = new HashMap<>(tuple("COORDINATED"));
    values.put("stop_ongoing_execution", "true");
    var parameters = new RebalanceParameters();
    parameters._requestContext = context(values);
    var error = assertThrows(UserRequestException.class, parameters::initParameters);
    assertTrue(error.getMessage().contains("stop_ongoing_execution"));
    assertNull(ParameterUtils.coordinatedExecutionRequest(context(Map.of(
        "recovery_control", "true", "stop_ongoing_execution", "true"))));
  }

  @Test
  public void testRemoveBrokerRejectsExplicitControlBeforeInitializingOtherParametersEvenForDryRun() {
    for (String key : new String[] {"recovery_control_mode", "recovery_control_session", "recovery_control_config_sha256"}) {
      var parameters = new RemoveBrokerParameters();
      parameters._requestContext = context(Map.of(key, "present", "dryrun", "true"));
      var error = assertThrows(UserRequestException.class, parameters::initParameters);
      assertTrue(error.getMessage().contains("recovery rebalance"));
    }
    var parameters = new RemoveBrokerParameters();
    parameters._requestContext = context(Map.of("recovery_control", "true"));
    assertThrows(UserRequestException.class, parameters::initParameters);
  }

  private static Map<String, String> tuple(String mode) {
    return Map.of("recovery_control", "true", "recovery_control_mode", mode,
        "recovery_control_session", "load-session-1", "recovery_control_config_sha256", HASH);
  }

  private static CruiseControlRequestContext context(Map<String, String> values) {
    Map<String, String[]> parameters = new HashMap<>();
    values.forEach((key, value) -> parameters.put(key, new String[] {value}));
    return contextWithParameters(parameters);
  }

  private static CruiseControlRequestContext contextWithParameters(Map<String, String[]> parameters) {
    CruiseControlRequestContext context = EasyMock.mock(CruiseControlRequestContext.class);
    EasyMock.expect(context.getParameterMap()).andReturn(parameters).anyTimes();
    parameters.forEach((key, value) -> EasyMock.expect(context.getParameter(key)).andReturn(value[0]).anyTimes());
    EasyMock.replay(context);
    return context;
  }
}
