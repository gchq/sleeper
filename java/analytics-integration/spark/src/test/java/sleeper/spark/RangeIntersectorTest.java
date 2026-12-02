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
    private static final Field ROW_KEY_FIELD = new Field("key", new StringType());
    private static final Schema SCHEMA = Schema.builder()
            .rowKeyFields(ROW_KEY_FIELD)
            .valueFields(new Field("value", new StringType()))
            .build();
    private static final RangeFactory RANGE_FACTORY = new RangeFactory(SCHEMA);

    @Test
    void shouldIntersectRangeWithExactRangeToGiveExactRange() {
        // Given
        Range range1 = RANGE_FACTORY.createExactRange(ROW_KEY_FIELD.getName(), "E");
        Range range2 = RANGE_FACTORY.createRangeCoveringAllValues(ROW_KEY_FIELD);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, RANGE_FACTORY);

        // Then
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
    }

    @Test
    void shouldIntersectRangeWithFullRangeToGiveRange() {
        // Given
        Range range1 = RANGE_FACTORY.createRange(ROW_KEY_FIELD.getName(), "E", true, "T", true);
        Range range2 = RANGE_FACTORY.createRangeCoveringAllValues(ROW_KEY_FIELD);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, RANGE_FACTORY);

        // Then
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
    }

    @Test
    void shouldIntersectTwoOverlappingRangesCorrectly() {
        // Given
        Range range1 = RANGE_FACTORY.createRange(ROW_KEY_FIELD.getName(), "E", true, "T", true);
        Range range2 = RANGE_FACTORY.createRange(ROW_KEY_FIELD.getName(), "F", true, "Z", true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, RANGE_FACTORY);

        // Then
        Range expectedRange = RANGE_FACTORY.createRange(ROW_KEY_FIELD.getName(), "F", true, "T", true);
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
    }

    @Test
    void shouldIntersectTwoNonOverlappingRangesToGiveNoRange() {
        // Given
        Range range1 = RANGE_FACTORY.createRange(ROW_KEY_FIELD.getName(), "E", true, "F", true);
        Range range2 = RANGE_FACTORY.createRange(ROW_KEY_FIELD.getName(), "G", true, "Z", true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, RANGE_FACTORY);

        // Then
        assertThat(optionalRange).isEmpty();
    }

    @Test
    void shouldIntersectTwoOverlappingByteArrayRanges() {
        // Given
        Field field = new Field("key", new ByteArrayType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{50}, false);
        Range range2 = rangeFactory.createRange(field, new byte[]{20}, true, new byte[]{90}, false);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).isPresent();
        assertThat(optionalRange.get().getMin()).isEqualTo(new byte[]{20});
        assertThat(optionalRange.get().getMax()).isEqualTo(new byte[]{50});
    }

    @Test
    void shouldIntersectByteArrayRangeWithRangeCoveringAllValues() {
        // Given
        Field field = new Field("key", new ByteArrayType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{50}, false);
        Range range2 = rangeFactory.createRangeCoveringAllValues(field);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).isPresent();
        assertThat(optionalRange.get().getMin()).isEqualTo(new byte[]{10});
        assertThat(optionalRange.get().getMax()).isEqualTo(new byte[]{50});
    }

    @Test
    void shouldIntersectTwoOverlappingIntRanges() {
        // Given
        Field field = new Field("key", new IntType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, -10, true, 50, true);
        Range range2 = rangeFactory.createRange(field, 20, true, 90, true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        Range expectedRange = rangeFactory.createRange(field, 20, true, 50, true);
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
    }

    @Test
    void shouldIntersectIntRangeWithRangeCoveringAllValues() {
        // Given
        Field field = new Field("key", new IntType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, -10, true, 50, true);
        Range range2 = rangeFactory.createRangeCoveringAllValues(field);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
    }

    @Test
    void shouldIntersectIntRangeWithExactRangeToGiveExactRange() {
        // Given
        Field field = new Field("key", new IntType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createExactRange(field, 20);
        Range range2 = rangeFactory.createRange(field, -10, true, 50, true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
    }

    @Test
    void shouldIntersectTwoNonOverlappingIntRangesToGiveNoRange() {
        // Given
        Field field = new Field("key", new IntType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, -10, true, 20, true);
        Range range2 = rangeFactory.createRange(field, 60, true, 95, true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).isEmpty();
    }

    @Test
    void shouldIntersectTwoOverlappingLongRanges() {
        // Given
        Field field = new Field("key", new LongType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, -10L, true, 50L, true);
        Range range2 = rangeFactory.createRange(field, 20L, true, 90L, true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        Range expectedRange = rangeFactory.createRange(field, 20L, true, 50L, true);
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(expectedRange));
    }

    @Test
    void shouldIntersectLongRangeWithRangeCoveringAllValues() {
        // Given
        Field field = new Field("key", new LongType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, -10L, true, 50L, true);
        Range range2 = rangeFactory.createRangeCoveringAllValues(field);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
    }

    @Test
    void shouldIntersectLongRangeWithExactRangeToGiveExactRange() {
        // Given
        Field field = new Field("key", new LongType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createExactRange(field, 20L);
        Range range2 = rangeFactory.createRange(field, -10L, true, 50L, true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).contains(RangeCanonicaliser.canonicaliseRange(range1));
    }

    @Test
    void shouldIntersectTwoNonOverlappingLongRangesToGiveNoRange() {
        // Given
        Field field = new Field("key", new LongType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, -10L, true, 20L, true);
        Range range2 = rangeFactory.createRange(field, 60L, true, 95L, true);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).isEmpty();
    }

    @Test
    void shouldIntersectByteArrayRangeWithExactRangeToGiveExactRange() {
        // Given
        Field field = new Field("key", new ByteArrayType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createExactRange(field, new byte[]{20});
        Range range2 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{50}, false);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        Range expectedRange = RangeCanonicaliser.canonicaliseRange(range1);
        assertThat(optionalRange).isPresent();
        assertThat(optionalRange.get().getMin()).isEqualTo(expectedRange.getMin());
        assertThat(optionalRange.get().getMax()).isEqualTo(expectedRange.getMax());
    }

    @Test
    void shouldIntersectTwoNonOverlappingByteArrayRangesToGiveNoRange() {
        // Given
        Field field = new Field("key", new ByteArrayType());
        RangeFactory rangeFactory = new RangeFactory(Schema.builder().rowKeyFields(field).build());
        Range range1 = rangeFactory.createRange(field, new byte[]{10}, true, new byte[]{20}, false);
        Range range2 = rangeFactory.createRange(field, new byte[]{60}, true, new byte[]{90}, false);

        // When
        Optional<Range> optionalRange = RangeIntersector.intersectRanges(range1, range2, rangeFactory);

        // Then
        assertThat(optionalRange).isEmpty();
    }
}
