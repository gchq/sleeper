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
package sleeper.spark;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.core.range.Range;
import sleeper.core.range.Range.RangeFactory;
import sleeper.core.range.RangeCanonicaliser;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArrayType;
import sleeper.core.schema.type.IntType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.StringType;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

public class RangeIntersectorTest {

    @Nested
    @DisplayName("Intersect ranges using StringType")
    class StringTypeRange {
        private final Field field = new Field("key", new StringType());
        private final RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());

        @Test
        void shouldIntersectExactRangeWithFullRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, "F");
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectExactRangeWithRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, "F");
            Range range2 = rangeFactory.createRange(field, "E", true, "T", true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectRangeWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, "E", true, "T", true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectTwoOverlappingRanges() {
            // Given
            Range range1 = rangeFactory.createRange(field, "E", true, "T", true);
            Range range2 = rangeFactory.createRange(field, "F", true, "Z", true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, "F", true, "T", true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectTwoOverlappingRangesWithExclusiveMinimums() {
            // Given
            Range range1 = rangeFactory.createRange(field, "E", false, "T", true);
            Range range2 = rangeFactory.createRange(field, "F", false, "Z", true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, "F", false, "T", true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangesWithSameMinimumWhenOneIsExclusive() {
            // Given
            Range range1 = rangeFactory.createRange(field, "F", true, "T", true);
            Range range2 = rangeFactory.createRange(field, "F", false, "Z", true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, "F", false, "T", true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangeWithExclusiveMinimumWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, "E", false, "T", true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldNotIntersectRangeWithExclusiveMinimumAtInclusiveMaximumOfOtherRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, "E", true, "F", true);
            Range range2 = rangeFactory.createRange(field, "F", false, "Z", true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }

        @Test
        void shouldIntersectTwoNonOverlappingRangesToGiveNoRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, "E", true, "F", true);
            Range range2 = rangeFactory.createRange(field, "G", true, "Z", true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }
    }

    @Nested
    @DisplayName("Intersect ranges using IntType")
    class IntTypeRange {
        private final Field field = new Field("key", new IntType());
        private final RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());

        @Test
        void shouldIntersectExactRangeWithFullRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, 20);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectExactRangeWithRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, 20);
            Range range2 = rangeFactory.createRange(field, -10, true, 50, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectRangeWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10, true, 50, true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectTwoOverlappingRanges() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10, true, 50, true);
            Range range2 = rangeFactory.createRange(field, 20, true, 90, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, 20, true, 50, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectTwoOverlappingRangesWithExclusiveMinimums() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10, false, 50, true);
            Range range2 = rangeFactory.createRange(field, 20, false, 90, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, 20, false, 50, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangesWithSameMinimumWhenOneIsExclusive() {
            // Given
            Range range1 = rangeFactory.createRange(field, 20, true, 50, true);
            Range range2 = rangeFactory.createRange(field, 20, false, 90, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, 20, false, 50, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangeWithExclusiveMinimumWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10, false, 50, true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldNotIntersectRangeWithExclusiveMinimumAtInclusiveMaximumOfOtherRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10, true, 20, true);
            Range range2 = rangeFactory.createRange(field, 20, false, 90, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }

        @Test
        void shouldIntersectTwoNonOverlappingRangesToGiveNoRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10, true, 20, true);
            Range range2 = rangeFactory.createRange(field, 60, true, 95, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }
    }

    @Nested
    @DisplayName("Intersect ranges using LongType")
    class LongTypeRange {
        private final Field field = new Field("key", new LongType());
        private final RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());

        @Test
        void shouldIntersectExactRangeWithFullRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, 20L);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectExactRangeWithRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, 20L);
            Range range2 = rangeFactory.createRange(field, -10L, true, 50L, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectRangeWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10L, true, 50L, true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectTwoOverlappingRanges() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10L, true, 50L, true);
            Range range2 = rangeFactory.createRange(field, 20L, true, 90L, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, 20L, true, 50L, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectTwoOverlappingRangesWithExclusiveMinimums() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10L, false, 50L, true);
            Range range2 = rangeFactory.createRange(field, 20L, false, 90L, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, 20L, false, 50L, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangesWithSameMinimumWhenOneIsExclusive() {
            // Given
            Range range1 = rangeFactory.createRange(field, 20L, true, 50L, true);
            Range range2 = rangeFactory.createRange(field, 20L, false, 90L, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, 20L, false, 50L, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangeWithExclusiveMinimumWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10L, false, 50L, true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldNotIntersectRangeWithExclusiveMinimumAtInclusiveMaximumOfOtherRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10L, true, 20L, true);
            Range range2 = rangeFactory.createRange(field, 20L, false, 90L, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }

        @Test
        void shouldIntersectTwoNonOverlappingRangesToGiveNoRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, -10L, true, 20L, true);
            Range range2 = rangeFactory.createRange(field, 60L, true, 95L, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }
    }

    @Nested
    @DisplayName("Intersect ranges using ByteArrayType")
    class ByteArrayTypeRange {
        private final Field field = new Field("key", new ByteArrayType());
        private final RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());

        @Test
        void shouldIntersectExactRangeWithFullRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, new byte[]{20});
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectExactRangeWithRangeToGiveExactRange() {
            // Given
            Range range1 = rangeFactory.createExactRange(field, new byte[]{20});
            Range range2 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{50}, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectRangeWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{50}, true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldIntersectTwoOverlappingRanges() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{50}, true);
            Range range2 = rangeFactory.createRange(field, new byte[]{20}, true, new byte[]{90}, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, new byte[]{20}, true, new byte[]{50}, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectTwoOverlappingRangesWithExclusiveMinimums() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{10}, false, new byte[]{50}, true);
            Range range2 = rangeFactory.createRange(field, new byte[]{20}, false, new byte[]{90}, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, new byte[]{20}, false, new byte[]{50}, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangesWithSameMinimumWhenOneIsExclusive() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{20}, true, new byte[]{50}, true);
            Range range2 = rangeFactory.createRange(field, new byte[]{20}, false, new byte[]{90}, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            Range expectedRange = rangeFactory.createRange(field, new byte[]{20}, false, new byte[]{50}, true);
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
        }

        @Test
        void shouldIntersectRangeWithExclusiveMinimumWithFullRangeToGiveRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{10}, false, new byte[]{50}, true);
            Range range2 = rangeFactory.createRangeCoveringAllValues(field);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
        }

        @Test
        void shouldNotIntersectRangeWithExclusiveMinimumAtInclusiveMaximumOfOtherRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{20}, true);
            Range range2 = rangeFactory.createRange(field, new byte[]{20}, false, new byte[]{90}, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }

        @Test
        void shouldIntersectTwoNonOverlappingRangesToGiveNoRange() {
            // Given
            Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{20}, true);
            Range range2 = rangeFactory.createRange(field, new byte[]{60}, true, new byte[]{90}, true);

            // When
            Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

            // Then
            assertThat(optionalRange).isEmpty();
        }
    }
}
