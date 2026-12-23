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

package com.linkedin.kafka.cruisecontrol.executor.recovery;


/** A manual writer or new execution conflicts with an active or unresolved recovery owner. */
public final class RecoveryControlOwnershipException extends IllegalStateException {
  private static final long serialVersionUID = 1L;
  private final String _executionId;

  /** Create a conflict retaining the owning execution identity for HTTP409 diagnostics. */
  public RecoveryControlOwnershipException(String executionId) {
    super("Recovery controls are owned by execution " + executionId + "; stop it and confirm cleanup before changing controls.");
    _executionId = executionId;
  }

  public String executionId() {
    return _executionId;
  }
}
