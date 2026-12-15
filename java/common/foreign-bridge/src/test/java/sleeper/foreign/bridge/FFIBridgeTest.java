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
package sleeper.foreign.bridge;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class FFIBridgeTest {

    @ParameterizedTest
    @CsvSource({
        "amd64, x86_64-unknown-linux-gnu",
        "x86_64, x86_64-unknown-linux-gnu",
        "aarch64, aarch64-unknown-linux-gnu",
        "arm64, aarch64-unknown-linux-gnu"})
    void shouldFindLibPathsForArchitecture(String osArch, String expectedTarget) {
        assertThat(FFIBridge.libPathsForArch(osArch)).containsExactly(
                "natives/" + expectedTarget + "/release",
                "natives/" + expectedTarget + "/debug");
    }

    @Test
    void shouldFailForUnsupportedArchitecture() {
        assertThatThrownBy(() -> FFIBridge.libPathsForArch("ppc64le"))
                .isInstanceOf(UnsatisfiedLinkError.class)
                .hasMessage("Unsupported CPU architecture for native library: ppc64le");
    }
}
