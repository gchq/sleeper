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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

public class FFIBridgeTest {

    @ParameterizedTest
    @ValueSource(strings = {"amd64", "x86_64"})
    void shouldTryX86PathsFirstOnX86(String osArch) {
        assertThat(FFIBridge.libPathsForArch(osArch)).containsExactly(
                "natives/x86_64-unknown-linux-gnu/release",
                "natives/x86_64-unknown-linux-gnu/debug",
                "natives/aarch64-unknown-linux-gnu/release",
                "natives/aarch64-unknown-linux-gnu/debug");
    }

    @ParameterizedTest
    @ValueSource(strings = {"aarch64", "arm64"})
    void shouldTryArmPathsFirstOnArm(String osArch) {
        assertThat(FFIBridge.libPathsForArch(osArch)).containsExactly(
                "natives/aarch64-unknown-linux-gnu/release",
                "natives/aarch64-unknown-linux-gnu/debug",
                "natives/x86_64-unknown-linux-gnu/release",
                "natives/x86_64-unknown-linux-gnu/debug");
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"ppc64le"})
    void shouldTryAllPathsInDefaultOrderForUnrecognisedArchitecture(String osArch) {
        assertThat(FFIBridge.libPathsForArch(osArch)).containsExactly(
                "natives/x86_64-unknown-linux-gnu/release",
                "natives/aarch64-unknown-linux-gnu/release",
                "natives/x86_64-unknown-linux-gnu/debug",
                "natives/aarch64-unknown-linux-gnu/debug");
    }
}
