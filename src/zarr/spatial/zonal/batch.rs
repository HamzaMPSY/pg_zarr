//! Reduce many polygons over one sparse, ordered scan. All polygons share
//! metadata, coordinate vectors, selectors and a single decoded chunk.

mod by_time;
mod plan;

use pgrx::pg_sys::panic::{ErrorReport, ErrorReportable};
use pgrx::prelude::*;
use std::collections::VecDeque;

use crate::zarr::chunk::IndexBounds;
use crate::zarr::selection::Selection;
use crate::zarr::spatial::grid::{
    CoordinateEnvelope, HorizontalAxes, axis_order, center_bounds_with_order,
    checked_window_cell_count,
};
use crate::zarr::spatial::postgis::{MAX_COVERAGE_CANDIDATES, PostgisCatalog};
use crate::zarr::spatial::temporal::horizontal_coverage;
use crate::zarr::zarr_fdw::ZarrFdw;
use crate::zarr::{ZarrFdwError, ZarrFdwResult};

use super::{
    SPATIAL_INTERRUPT_POLL_CELLS, ZonalAccumulator, ZonalScan, ZonalStatsRow, numeric_cell_to_f64,
    visit_covered_batch, with_zonal_scan,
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
    let rows = with_zonal_scan(
        foreign_table,
        Some(dimension_selectors),
        ZonalScan::Slice,
        |fdw, postgis| {
            let rows = reduce_batch(fdw, postgis, &regions, None)?;
            fdw.report_batch_io();
            Ok(rows)
        },
    )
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

fn prepare_schedule(
    fdw: &ZarrFdw,
    postgis: &PostgisCatalog,
    regions: &[&[u8]],
    srid: i32,
    axes: HorizontalAxes,
    shape: [usize; 2],
    selected: bool,
) -> ZarrFdwResult<Schedule> {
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
    Ok(schedule)
}

fn reduce_batch(
    fdw: &mut ZarrFdw,
    postgis: &PostgisCatalog,
    regions: &[&[u8]],
    time: Option<(usize, IndexBounds)>,
) -> ZarrFdwResult<Vec<ZonalStatsRow>> {
    fdw.spatial_value_column()?;
    let srid = fdw.resolved_spatial_crs()?.epsg;
    let axes = fdw.spatial_horizontal_axes()?;
    let selected = if let Some((axis, _)) = time {
        fdw.apply_spatial_dimension_selectors(
            "zarr_zonal_stats_batch_by_time",
            &[axes.x, axes.y, axis],
        )?
    } else {
        fdw.apply_spatial_dimension_selectors("zarr_zonal_stats_batch", &[axes.x, axes.y])?
    };
    let (mut base, shape) = fdw.spatial_batch_base(axes)?;
    let slices = if let Some((axis, bounds)) = time {
        let mut filter = vec![None; base.rank()];
        filter[axis] = Some(bounds);
        base = base.intersect(Selection::from_axis_bounds(filter));
        bounds.end - bounds.start + 1
    } else {
        1
    };
    let mut schedule = prepare_schedule(fdw, postgis, regions, srid, axes, shape, selected)?;
    schedule.prepare(slices)?;

    // The time range and result product were bounded before scan setup.
    let mut totals = Vec::with_capacity(regions.len() * slices);
    for i in 0..regions.len() * slices {
        if i.is_multiple_of(SPATIAL_INTERRUPT_POLL_CELLS) {
            fdw.spatial_check_for_interrupt()?;
        }
        totals.push(ZonalAccumulator::default());
    }
    let mut block = Vec::new();
    let mut candidates = Vec::new();
    // Multi-slice windows already prefetch along the time axis. For one
    // slice, overlap only the exact horizontal chunks in the sparse schedule.
    let depth = if slices == 1 && schedule.chunks().nth(1).is_some() {
        fdw.batch_prefetch_depth()?
    } else {
        1
    };
    let mut chunks = schedule.chunks();
    let mut ahead = VecDeque::with_capacity(depth);
    loop {
        fdw.spatial_check_for_interrupt()?;
        if depth > 1 {
            for (window, members) in chunks.by_ref().take(depth - ahead.len()) {
                let plan = fdw.prefetch_batch_window(&base, axes, swap_if_needed(axes, window))?;
                ahead.push_back((window, members, plan));
            }
        }
        let (window, members) = if let Some((window, members, plan)) = ahead.pop_front() {
            fdw.load_batch_window(plan)?;
            (window, members)
        } else if let Some((window, members)) = chunks.next() {
            fdw.restrict_batch_window(&base, axes, swap_if_needed(axes, window))?;
            (window, members)
        } else {
            break;
        };
        let cells = checked_window_cell_count(&window)?;
        // Compute each clipped member's exact mask once for all times. Only
        // this horizontal chunk's masks are live, bounded by schedule.prepare.
        let mut masks = Vec::new();
        if slices > 1 {
            for member in members {
                masks.push(horizontal_coverage(
                    fdw,
                    postgis,
                    regions[member.region],
                    srid,
                    axes,
                    swap_if_needed(axes, member.clip),
                    checked_window_cell_count(&member.clip)?,
                )?);
            }
        }

        for slice in 0..slices {
            let expected = time.map(|(axis, bounds)| (axis, bounds.start + slice));
            let mut start = 0;
            while start < cells {
                // End the block at the slice boundary even if this physical
                // chunk also contains the following time step.
                let size = MAX_COVERAGE_CANDIDATES.min(cells - start);
                block.clear();
                fdw.read_spatial_batch_block(size, expected, depth > 1, |cell, value| {
                    block.push((cell, value.as_ref().map(numeric_cell_to_f64).transpose()?));
                    Ok(())
                })?;
                if block.len() != size {
                    return Err(ZarrFdwError::InvalidMetadata(
                        "batch scan ended before the requested window was complete".to_string(),
                    ));
                }
                for (i, member) in members.iter().enumerate() {
                    member.append_overlap(window, start, &block, &mut candidates);
                    if candidates.is_empty() {
                        continue;
                    }
                    let total = &mut totals[slice * regions.len() + member.region];
                    if let Some(mask) = masks.get(i) {
                        fdw.spatial_check_for_interrupt()?;
                        for (cell, value) in candidates.drain(..) {
                            if mask.contains(cell.x_index, cell.y_index)? {
                                total.observe(value)?;
                            }
                        }
                    } else {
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
                start += size;
            }
        }
    }
    totals
        .into_iter()
        .enumerate()
        .map(|(i, total)| {
            if i.is_multiple_of(SPATIAL_INTERRUPT_POLL_CELLS) {
                fdw.spatial_check_for_interrupt()?;
            }
            total.finish(srid)
        })
        .collect()
}
