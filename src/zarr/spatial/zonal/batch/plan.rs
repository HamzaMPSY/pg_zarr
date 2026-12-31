//! A horizontal chunk schedule shared by every selected time slice.
//! Bounds and chunk keys use native (slow, fast) order.

use crate::zarr::chunk::IndexBounds;
use crate::zarr::spatial::grid::checked_window_cell_count;
use crate::zarr::{ZarrFdwError, ZarrFdwResult};

use super::super::MAX_SPATIAL_CANDIDATE_CELLS;

const MAX_MEMBERSHIPS: usize = 262_144;
pub(super) type Bounds = [IndexBounds; 2];

#[derive(Debug)]
pub(super) struct Member {
    pub region: usize,
    chunk: [usize; 2],
    pub(super) clip: Bounds,
}

#[derive(Default)]
pub(super) struct Schedule {
    members: Vec<Member>,
    candidates: usize,
}

impl Schedule {
    pub fn add(&mut self, region: usize, window: Bounds, shape: [usize; 2]) -> ZarrFdwResult<()> {
        self.candidates = add_cells(self.candidates, &window)?;
        // Positive chunk extents and nonempty bounds come from validated metadata.
        let ranges = std::array::from_fn(|i| IndexBounds {
            start: window[i].start / shape[i],
            end: window[i].end / shape[i],
        });
        let pairs = checked_window_cell_count(&ranges)?;
        if pairs > MAX_MEMBERSHIPS - self.members.len() {
            return Err(ZarrFdwError::InvalidGeometry(format!(
                "polygon batch exceeds {MAX_MEMBERSHIPS} region/chunk pairs"
            )));
        }
        for outer in ranges[0].start..=ranges[0].end {
            for inner in ranges[1].start..=ranges[1].end {
                let chunk = [outer, inner];
                let clip = std::array::from_fn(|i| {
                    let origin = chunk[i] * shape[i];
                    IndexBounds {
                        start: window[i].start.max(origin),
                        end: window[i].end.min(origin.saturating_add(shape[i] - 1)),
                    }
                });
                self.members.push(Member {
                    region,
                    chunk,
                    clip,
                });
            }
        }
        Ok(())
    }

    pub fn prepare(&mut self, slices: usize) -> ZarrFdwResult<()> {
        // Divide first so even a very large slice count cannot overflow.
        if self.members.len() > MAX_MEMBERSHIPS / slices {
            return Err(ZarrFdwError::InvalidGeometry(format!(
                "polygon batch exceeds {MAX_MEMBERSHIPS} region/chunk pairs across time"
            )));
        }
        self.members.sort_unstable_by_key(|member| member.chunk);
        // The joined window inside one chunk can bridge gaps. Bound this
        // work separately from actual region/cell pairs, before any data GET.
        let mut scanned = 0;
        for (window, _) in self.chunks() {
            scanned = add_cells(scanned, &window)?;
        }
        if scanned.max(self.candidates) > MAX_SPATIAL_CANDIDATE_CELLS / slices {
            return Err(ZarrFdwError::InvalidGeometry(format!(
                "polygon batch exceeds the {MAX_SPATIAL_CANDIDATE_CELLS}-cell safety limit across time"
            )));
        }
        Ok(())
    }

    pub fn chunks(&self) -> impl Iterator<Item = (Bounds, &[Member])> {
        self.members
            .chunk_by(|a, b| a.chunk == b.chunk)
            .map(|members| {
                let mut window = members[0].clip;
                for member in &members[1..] {
                    for (axis, clip) in window.iter_mut().zip(member.clip) {
                        axis.start = axis.start.min(clip.start);
                        axis.end = axis.end.max(clip.end);
                    }
                }
                (window, members)
            })
    }
}

fn add_cells(total: usize, window: &Bounds) -> ZarrFdwResult<usize> {
    let n = checked_window_cell_count(window)?;
    if n > MAX_SPATIAL_CANDIDATE_CELLS - total {
        return Err(ZarrFdwError::InvalidGeometry(format!(
            "polygon batch exceeds the {MAX_SPATIAL_CANDIDATE_CELLS}-cell safety limit"
        )));
    }
    Ok(total + n)
}

impl Member {
    /// Append only the member's subrows of this flat, C-order block. A region
    /// never loops over the full chunk or a gap between distant polygons.
    pub fn append_overlap<T: Copy>(
        &self,
        window: Bounds,
        start: usize,
        block: &[T],
        out: &mut Vec<T>,
    ) {
        let [outer, inner] = window;
        let width = inner.end - inner.start + 1;
        let end = start + block.len();
        let first = self.clip[0].start.max(outer.start + start / width);
        let last = self.clip[0].end.min(outer.start + (end - 1) / width);
        for row in first..=last {
            let offset = (row - outer.start) * width;
            let lo = start.max(offset + (self.clip[1].start - inner.start));
            let hi = end.min(offset + (self.clip[1].end - inner.start) + 1);
            if lo < hi {
                out.extend_from_slice(&block[lo - start..hi - start]);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounds(start: usize, end: usize) -> IndexBounds {
        IndexBounds { start, end }
    }

    #[test]
    fn group_overlapping_members_once_without_spanning_gaps() {
        let mut plan = Schedule::default();
        plan.add(0, [bounds(100, 101), bounds(200, 202)], [4, 8])
            .unwrap();
        plan.add(1, [bounds(1, 4), bounds(7, 9)], [4, 8]).unwrap();
        plan.add(2, [bounds(0, 1), bounds(6, 6)], [4, 8]).unwrap();
        plan.prepare(1).unwrap();
        let chunks: Vec<_> = plan.chunks().collect();
        assert_eq!(
            chunks
                .iter()
                .map(|(_, members)| members[0].chunk)
                .collect::<Vec<_>>(),
            [[0, 0], [0, 1], [1, 0], [1, 1], [25, 25]]
        );
        assert_eq!(chunks[0].1.len(), 2);
        assert_eq!(chunks[0].0, [bounds(0, 3), bounds(6, 7)]);
        assert_eq!(chunks[3].0, [bounds(4, 4), bounds(8, 9)]);
    }

    #[test]
    fn clipped_rows_remain_in_order_across_partial_blocks() {
        let member = Member {
            region: 0,
            chunk: [0, 0],
            clip: [bounds(5, 6), bounds(11, 12)],
        };
        let window = [bounds(4, 7), bounds(10, 13)];
        let cells: Vec<_> = (0..16).collect();
        for size in 1..=16 {
            let mut out = Vec::new();
            for (i, block) in cells.chunks(size).enumerate() {
                member.append_overlap(window, i * size, block, &mut out);
            }
            assert_eq!(out, [5, 6, 9, 10]);
        }
    }

    #[test]
    fn reject_expansion_before_data_reads() {
        let mut plan = Schedule::default();
        assert!(
            plan.add(0, [bounds(0, MAX_MEMBERSHIPS), bounds(0, 0)], [1, 1])
                .is_err()
        );
        assert!(plan.members.is_empty());
        let mut plan = Schedule::default();
        for i in [0, 4095] {
            plan.add(i, [bounds(i, i); 2], [4096; 2]).unwrap();
        }
        assert!(plan.prepare(1).is_err());
        let mut plan = Schedule::default();
        plan.add(0, [bounds(0, 2499); 2], [4096; 2]).unwrap();
        assert!(plan.add(1, [bounds(0, 2499); 2], [4096; 2]).is_err());
    }

    #[test]
    fn time_expansion_bounds_memberships_merged_windows_and_overlaps() {
        let mut plan = Schedule::default();
        plan.add(0, [bounds(0, 1); 2], [1, 1]).unwrap();
        plan.prepare(MAX_MEMBERSHIPS / 4).unwrap();
        assert!(plan.prepare(MAX_MEMBERSHIPS / 4 + 1).is_err());

        let mut plan = Schedule::default();
        for i in [0, 2499] {
            plan.add(i, [bounds(i, i); 2], [4096; 2]).unwrap();
        }
        assert!(plan.prepare(2).is_err());

        let mut plan = Schedule::default();
        for i in 0..2 {
            plan.add(i, [bounds(0, 1599); 2], [4096; 2]).unwrap();
        }
        assert!(plan.prepare(2).is_err());
    }
}
