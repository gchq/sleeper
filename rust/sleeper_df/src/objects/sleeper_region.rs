//! Sleeper region FFI structs.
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
use crate::objects::FFIRowKeyValue;
use color_eyre::eyre::bail;
use sleeper_core::{ColRange, PartitionBound, SleeperRegion};
use std::{borrow::Borrow, collections::HashMap, slice};

/// Represents a Sleeper region in a C ABI struct.
///
/// Java arrays are transferred with a length. They should all be the same length in this struct.
///
/// *THIS IS A C COMPATIBLE FFI STRUCT!* If you updated this struct (field ordering, types, etc.),
/// you MUST update the corresponding Java definition in java/common/foreign-bridge/src/main/java/sleeper/foreign/FFISleeperRegion.java.
/// The order and types of the fields must match exactly.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct FFISleeperRegion {
    /// Length of all other arrays in this struct.
    pub number_of_dimensions: usize,
    /// Minimum boundary values. May not contain NULL pointers.
    pub mins: *const FFIRowKeyValue,
    /// Maximum boundary values. May contain NULL pointers.
    pub maxs: *const FFIRowKeyValue,
    /// Whether minimum boundaries are inclusive (true) or exclusive (false).
    pub mins_inclusive: *const bool,
    /// Whether maximum boundaries are inclusive (true) or exclusive (false).
    pub maxs_inclusive: *const bool,
    /// Array of dimension indexes in the row key.
    pub dimension_indexes: *const usize,
}

impl<'a> FFISleeperRegion {
    pub fn to_sleeper_region<T: Borrow<str>>(
        region: &'a FFISleeperRegion,
        row_key_cols: &[T],
    ) -> Result<SleeperRegion<'a>, color_eyre::Report> {
        if region.number_of_dimensions < 1 {
            bail!("FFISleeperRegion number_of_dimensions cannot be 0");
        }
        if region.mins.is_null() {
            bail!("FFISleeperRegion mins cannot be NULL");
        }
        if region.maxs.is_null() {
            bail!("FFISleeperRegion maxs cannot be NULL");
        }
        if region.mins_inclusive.is_null() {
            bail!("FFISleeperRegion mins_inclusive cannot be NULL");
        }
        if region.maxs_inclusive.is_null() {
            bail!("FFISleeperRegion maxs_inclusive cannot be NULL");
        }
        if region.dimension_indexes.is_null() {
            bail!("FFISleeperRegion dimension_indexes cannot be NULL");
        }

        let region_mins_inclusive =
            unsafe { slice::from_raw_parts(region.mins_inclusive, region.number_of_dimensions) };
        let region_maxs_inclusive =
            unsafe { slice::from_raw_parts(region.maxs_inclusive, region.number_of_dimensions) };

        let region_mins =
            unsafe { slice::from_raw_parts(region.mins, region.number_of_dimensions) }
                .iter()
                .map(PartitionBound::try_from)
                .collect::<Result<Vec<_>, _>>()?;

        // Sleeper region minimums cannot contain unbounded values
        if region_mins
            .iter()
            .any(|e| matches!(e, PartitionBound::Unbounded))
        {
            bail!("FFISleeperRegion mins array contained unbounded element");
        }

        // but maximums can
        let region_maxs =
            unsafe { slice::from_raw_parts(region.maxs, region.number_of_dimensions) }
                .iter()
                .map(PartitionBound::try_from)
                .collect::<Result<Vec<_>, _>>()?;

        let dimension_indexes =
            unsafe { slice::from_raw_parts(region.dimension_indexes, region.number_of_dimensions) };

        let mut map = HashMap::with_capacity(row_key_cols.len());

        for dimension in dimension_indexes {
            let row_key = &row_key_cols[*dimension];
            map.insert(
                String::from(row_key.borrow()),
                ColRange {
                    lower: region_mins[*dimension],
                    lower_inclusive: region_mins_inclusive[*dimension],
                    upper: region_maxs[*dimension],
                    upper_inclusive: region_maxs_inclusive[*dimension],
                },
            );
        }
        Ok(SleeperRegion::new(map))
    }
}
