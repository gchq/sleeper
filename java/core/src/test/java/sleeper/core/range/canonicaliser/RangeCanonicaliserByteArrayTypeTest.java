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
package sleeper.core.range.canonicaliser;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import sleeper.core.range.Range;
import sleeper.core.range.Range.RangeFactory;
import sleeper.core.range.RangeCanonicaliser;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArrayType;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

public class RangeCanonicaliserByteArrayTypeTest {
    private Field field;
    private RangeFactory rangeFactory;

    @BeforeEach
    public void setup() {
        field = new Field("key", new ByteArrayType());
        Schema schema = Schema.builder().rowKeyFields(field).build();
        rangeFactory = new RangeFactory(schema);
    }

    @Test
    public void shouldCanonicaliseRangeMinInclusiveMaxExclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, new byte[]{10});

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        assertThat(range.isInCanonicalForm()).isTrue();
        assertThat(canonicalisedRange).isEqualTo(range);
    }

    @Test
    public void shouldCanonicaliseRangeMinInclusiveMaxInclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, true, new byte[]{10}, true);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        assertThat(range.isInCanonicalForm()).isFalse();
        assertThat(canonicalisedRange).isEqualTo(rangeFactory.createRange(field, new byte[]{1}, new byte[]{10, 0}));
    }

    @Test
    public void shouldCanonicaliseRangeMinExclusiveMaxInclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, false, new byte[]{10}, true);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        assertThat(range.isInCanonicalForm()).isFalse();
        assertThat(canonicalisedRange).isEqualTo(rangeFactory.createRange(field, new byte[]{1, 0}, new byte[]{10, 0}));
    }

    @Test
    public void shouldCanonicaliseRangeMinExclusiveMaxExclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, false, new byte[]{10}, false);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        assertThat(range.isInCanonicalForm()).isFalse();
        assertThat(canonicalisedRange).isEqualTo(rangeFactory.createRange(field, new byte[]{1, 0}, new byte[]{10}));
    }

    @Test
    public void shouldAlreadyBeCanonicalWhenMaxIsNullExclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, true, null, false);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        assertThat(range.isInCanonicalForm()).isTrue();
        assertThat(canonicalisedRange).isEqualTo(range);
    }

    @Test
    public void shouldSetRangeToMaxExclusiveWhenSpecifiedAsNullInclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, true, null, true);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then;
        assertThat(range.isInCanonicalForm()).isTrue();
        assertThat(canonicalisedRange).isEqualTo(range);
    }

    @Test
    public void shouldExcludeLongerValueWithMaxAsPrefixWhenMaxInclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, true, new byte[]{10}, true);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        // The canonical maximum is exclusive, so it must be after the original maximum, and not after any other value
        byte[] max = (byte[]) canonicalisedRange.getMax();
        assertThat(compareAsRowsAreFiltered(max, new byte[]{10})).isPositive();
        assertThat(compareAsRowsAreFiltered(max, new byte[]{10, 0})).isNotPositive();
        assertThat(compareAsRowsAreFiltered(max, new byte[]{10, 1})).isNotPositive();
    }

    @Test
    public void shouldIncludeLongerValueWithMinAsPrefixWhenMinExclusive() {
        //Given
        Range range = rangeFactory.createRange(field, new byte[]{1}, false, new byte[]{10}, false);

        //When
        Range canonicalisedRange = RangeCanonicaliser.canonicaliseRange(range);

        //Then
        // The canonical minimum is inclusive, so it must be after the original minimum, and not after any other value
        byte[] min = (byte[]) canonicalisedRange.getMin();
        assertThat(compareAsRowsAreFiltered(min, new byte[]{1})).isPositive();
        assertThat(compareAsRowsAreFiltered(min, new byte[]{1, 0})).isNotPositive();
        assertThat(compareAsRowsAreFiltered(min, new byte[]{1, 1})).isNotPositive();
    }

    // Rows are filtered by Parquet or DataFusion, which both compare byte arrays with each byte unsigned
    private static int compareAsRowsAreFiltered(byte[] value1, byte[] value2) {
        return Arrays.compareUnsigned(value1, value2);
    }
}
