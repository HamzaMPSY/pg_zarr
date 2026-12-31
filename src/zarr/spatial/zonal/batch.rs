//! Reduce many polygons over one sparse, ordered scan. All polygons share
//! metadata, coordinate vectors, selectors and a single decoded chunk.

mod plan;

use pgrx::pg_sys::panic::{ErrorReport, ErrorReportable};
use pgrx::prelude::*;
use supabase_wrappers::prelude::{ForeignDataWrapper, Row};

use crate::zarr::spatial::grid::{
    CoordinateEnvelope, HorizontalAxes, axis_order, center_bounds_with_order,
};
use crate::zarr::spatial::postgis::{MAX_COVERAGE_CANDIDATES, PostgisCatalog};
use crate::zarr::zarr_fdw::ZarrFdw;
use crate::zarr::{ZarrFdwError, ZarrFdwResult};

use super::{
    SPATIAL_INTERRUPT_POLL_CELLS, ZonalAccumulator, ZonalStatsRow, row_value, visit_covered_batch,
    with_zonal_scan,
};
use plan::Schedule;

const MAX_REGIONS: usize = 4096;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

#[allow(clippy::type_complexity)]
#[pg_extern(create_or_replace, volatile, parallel_unsafe)]
fn zarr_zonal_stats_batch(
    foreign_table: &str,
    regions_ewkb: Array<'_, &[u8]>,
    dimension_selectors: default!(&str, "'{}'"),
) -> TableIterator<
    'static,
    (
        name!(region_index, i64),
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
    let rows = with_zonal_scan(foreign_table, Some(dimension_selectors), |fdw, postgis| {
        reduce_batch(fdw, postgis, &regions)
    })
    .map_err(ErrorReport::from)
    .unwrap_or_report();
    TableIterator::new(rows.into_iter().enumerate().map(|(i, row)| {
        (
            (i + 1) as i64,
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

fn checked_regions<'a>(array: &'a Array<'_, &[u8]>) -> ZarrFdwResult<Vec<&'a [u8]>> {
    if array.len() > MAX_REGIONS {
        return Err(ZarrFdwError::InvalidGeometry(format!(
            "polygon batch exceeds the {MAX_REGIONS}-region limit"
        )));
    }
    let mut remaining = MAX_BATCH_BYTES;
    let mut regions = Vec::with_capacity(array.len());
    for (i, region) in array.iter().enumerate() {
        let region = region.ok_or_else(|| {
            ZarrFdwError::InvalidGeometry(format!("regions_ewkb entry {} is NULL", i + 1))
        })?;
        remaining = remaining.checked_sub(region.len()).ok_or_else(|| {
            ZarrFdwError::InvalidGeometry(format!(
                "polygon batch exceeds the {MAX_BATCH_BYTES}-byte EWKB limit"
            ))
        })?;
        regions.push(region);
    }
    Ok(regions)
}

/// Convert [x,y] to native order or vice versa. All other axes are singletons.
fn swap_if_needed<T>(axes: HorizontalAxes, mut pair: [T; 2]) -> [T; 2] {
    if axes.x > axes.y {
        pair.swap(0, 1);
    }
    pair
}

fn reduce_batch(
    fdw: &mut ZarrFdw,
    postgis: &PostgisCatalog,
    regions: &[&[u8]],
) -> ZarrFdwResult<Vec<ZonalStatsRow>> {
    let value_column = fdw.spatial_value_column()?.to_string();
    let srid = fdw.resolved_spatial_crs()?.epsg;
    let axes = fdw.spatial_horizontal_axes()?;
    let selected =
        fdw.apply_spatial_dimension_selectors("zarr_zonal_stats_batch", &[axes.x, axes.y])?;
    let (base, shape) = fdw.spatial_batch_base(axes)?;
    let shape = swap_if_needed(axes, shape);
    let mut schedule = Schedule::default();
    let (_, x, y) = fdw.spatial_horizontal_coordinates()?;
    let (x_order, y_order) = (axis_order(x), axis_order(y));
    for (i, &region) in regions.iter().enumerate() {
        // Reject malformed regions even when the selectors yield an empty slice.
        let env =
            postgis.transform_ewkb_geometry_envelope(region, fdw.spatial_array_path(), srid)?;
        CoordinateEnvelope::new(env.xmin, env.ymin, env.xmax, env.ymax)?;
        if !selected {
            continue;
        }
        let Some(xb) = center_bounds_with_order(x, x_order, env.xmin, env.xmax) else {
            continue;
        };
        let Some(yb) = center_bounds_with_order(y, y_order, env.ymin, env.ymax) else {
            continue;
        };
        schedule.add(i, swap_if_needed(axes, [xb, yb]), shape)?;
    }
    schedule.prepare()?;

    let mut totals: Vec<_> = regions
        .iter()
        .map(|_| ZonalAccumulator::default())
        .collect();
    let mut row = Row::new();
    let mut block = Vec::new();
    let mut candidates = Vec::new();
    for (window, members) in schedule.chunks() {
        fdw.spatial_check_for_interrupt()?;
        fdw.restrict_batch_window(&base, axes, swap_if_needed(axes, window))?;
        let mut start = 0;
        loop {
            // The FDW emits the selected rectangle in C order. Clip a bounded
            // block for each overlapping region, preserving that order.
            block.clear();
            while block.len() < MAX_COVERAGE_CANDIDATES
                && <ZarrFdw as ForeignDataWrapper<ZarrFdwError>>::iter_scan(fdw, &mut row)?
                    .is_some()
            {
                if block.len().is_multiple_of(SPATIAL_INTERRUPT_POLL_CELLS) {
                    fdw.spatial_check_for_interrupt()?;
                }
                block.push((
                    fdw.spatial_last_emitted_cell(axes)?,
                    row_value(&row, &value_column)?,
                ));
            }
            if block.is_empty() {
                break;
            }
            for member in members {
                member.append_overlap(window, start, &block, &mut candidates);
                if !candidates.is_empty() {
                    let total = &mut totals[member.region];
                    visit_covered_batch(
                        postgis,
                        regions[member.region],
                        fdw,
                        srid,
                        &mut candidates,
                        &mut |cell| total.observe(cell.value),
                    )?;
                }
            }
            start += block.len();
        }
    }
    totals.into_iter().map(|total| total.finish(srid)).collect()
}
