//! Batch statistics for a half-open interval of physical time indexes.

use pgrx::datum::TimestampWithTimeZone;
use pgrx::pg_sys::panic::{ErrorReport, ErrorReportable};
use pgrx::prelude::*;

use crate::zarr::chunk::IndexBounds;
use crate::zarr::{ZarrFdwError, ZarrFdwResult};

use super::super::{MAX_SPATIAL_OUTPUT_CELLS, SPATIAL_INTERRUPT_POLL_CELLS, ZonalScan};
use super::{checked_regions, reduce_batch, with_zonal_scan};

#[allow(clippy::type_complexity)]
#[pg_extern(create_or_replace, volatile, parallel_unsafe)]
fn zarr_zonal_stats_batch_by_time(
    foreign_table: &str,
    regions_ewkb: Array<'_, &[u8]>,
    start_index: i64,
    stop_index: i64,
    dimension_selectors: default!(&str, "'{}'"),
) -> TableIterator<
    'static,
    (
        name!(region_index, i64),
        name!(time_index, i64),
        name!(time, TimestampWithTimeZone),
        name!(count, i64),
        name!(valid_count, i64),
        name!(min, Option<f64>),
        name!(max, Option<f64>),
        name!(sum, Option<f64>),
        name!(avg, Option<f64>),
        name!(srid, i32),
    ),
> {
    let regions = checked_regions(&regions_ewkb)
        .map_err(ErrorReport::from)
        .unwrap_or_report();
    let width = regions.len();
    let bounds = time_bounds(start_index, stop_index, width)
        .map_err(ErrorReport::from)
        .unwrap_or_report();
    let (times, rows) = with_zonal_scan(
        foreign_table,
        Some(dimension_selectors),
        ZonalScan::TimeRange(bounds),
        |fdw, postgis| {
            let axis = fdw.spatial_batch_time_axis()?;
            // Validate the end even if no polygon overlaps the array.
            fdw.spatial_coordinate_at_index(axis, bounds.end)
                .map_err(|_| {
                    ZarrFdwError::InvalidMetadata(format!(
                        "time index range [{start_index}, {stop_index}) exceeds the time axis"
                    ))
                })?;
            let mut times = Vec::with_capacity(bounds.end - bounds.start + 1);
            for index in bounds.start..=bounds.end {
                if times.len().is_multiple_of(SPATIAL_INTERRUPT_POLL_CELLS) {
                    fdw.spatial_check_for_interrupt()?;
                }
                times.push(fdw.spatial_time_at_index(axis, index)?);
            }
            let rows = reduce_batch(fdw, postgis, &regions, Some((axis, bounds)))?;
            fdw.report_batch_io();
            Ok((times, rows))
        },
    )
    .map_err(ErrorReport::from)
    .unwrap_or_report();

    // A zero-width input has no rows, so the mapping closure never runs.
    TableIterator::new(rows.into_iter().enumerate().map(move |(i, row)| {
        let offset = i / width;
        (
            (i % width + 1) as i64,
            start_index + offset as i64,
            times[offset],
            row.count,
            row.valid_count,
            row.min,
            row.max,
            row.sum,
            row.avg,
            row.srid,
        )
    }))
}

fn time_bounds(start: i64, stop: i64, regions: usize) -> ZarrFdwResult<IndexBounds> {
    let invalid = || {
        ZarrFdwError::InvalidMetadata(
            "time index range requires 0 <= start_index < stop_index".to_string(),
        )
    };
    let start = usize::try_from(start).map_err(|_| invalid())?;
    let stop = usize::try_from(stop).map_err(|_| invalid())?;
    if start >= stop {
        return Err(invalid());
    }
    // Bound time decoding even for an empty polygon array.
    if stop - start > MAX_SPATIAL_OUTPUT_CELLS / regions.max(1) {
        return Err(ZarrFdwError::InvalidGeometry(format!(
            "time index range exceeds the {MAX_SPATIAL_OUTPUT_CELLS} time-step or output-row limit"
        )));
    }
    Ok(IndexBounds {
        start,
        end: stop - 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_are_half_open_and_products_are_bounded_before_allocation() {
        assert_eq!(
            time_bounds(17, 41, 13).unwrap(),
            IndexBounds { start: 17, end: 40 }
        );
        for (start, stop) in [(-1, 2), (0, 0), (1, 0), (0, i64::MAX)] {
            assert!(time_bounds(start, stop, 0).is_err());
        }
        assert!(time_bounds(0, 250_000, 4).is_ok());
        assert!(time_bounds(0, 250_001, 4).is_err());
    }
}
