/*
 * Copyright 2022-2026 Crown Copyright
 *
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
package sleeper.core.statestore.exception;

import sleeper.core.statestore.StateStoreException;

/**
 * An exception for when an update to the state store is invalid. This may be because it is invalid against the current
 * state of the state store, or because the update is invalid in itself. Retrying the same update will not succeed.
 * <p>
 * This is usually thrown when validating a transaction before it is added to the log, but may also be thrown when
 * checking preconditions before an update, when querying the state store to check whether an update has been applied,
 * or when creating a transaction.
 */
public class StateStoreValidationException extends StateStoreException {

    public StateStoreValidationException(String message) {
        super(message);
    }

    public StateStoreValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}
