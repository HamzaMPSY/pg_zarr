//! A bin is only a grouping hint. Its exact extrema enclose every assigned
//! center, even for descending, irregular, transposed or unordered coordinates.

use super::{ZarrFdwError, ZarrFdwResult};

const SIDE: usize = 8;
const BINS: usize = SIDE * SIDE;
const MIN_BLOCK_CANDIDATES: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Shape {
    Point,
    Envelope,
}

fn extend(bounds: &mut [f64; 4], (x, y): (f64, f64)) {
    bounds[0] = bounds[0].min(x);
    bounds[1] = bounds[1].min(y);
    bounds[2] = bounds[2].max(x);
    bounds[3] = bounds[3].max(y);
}

fn bin(value: f64, lo: f64, hi: f64) -> usize {
    // Even if scaling loses precision, only the amount of fallback work
    // changes. The actual box is built independently from assigned points.
    (((value - lo) / (hi - lo) * SIDE as f64) as usize).min(SIDE - 1)
}

/// The SQL callback returns NULL for mixed or uncertain envelopes. Only
/// those centers are sent through the exact point predicate, in input order.
pub(super) fn mask(
    points: &[(f64, f64)],
    bulk: bool,
    query: impl Fn(Shape, &[f64]) -> ZarrFdwResult<Vec<Option<bool>>>,
) -> ZarrFdwResult<Vec<bool>> {
    let mut mask = vec![None; points.len()];
    if bulk && points.len() >= MIN_BLOCK_CANDIDATES {
        let empty = [f64::MAX, f64::MAX, f64::MIN, f64::MIN];
        let mut extent = empty;
        for &point in points {
            extend(&mut extent, point);
        }
        let [left, bottom, right, top] = extent;
        if left < right && bottom < top {
            let mut boxes = [empty; BINS];
            let keys = points
                .iter()
                .map(|&(x, y)| {
                    let key = bin(x, left, right) + SIDE * bin(y, bottom, top);
                    extend(&mut boxes[key], (x, y));
                    key
                })
                .collect::<Vec<_>>();
            let classes = query(Shape::Envelope, boxes.as_flattened())?;
            check_length(&classes, BINS)?;
            for (result, key) in mask.iter_mut().zip(keys) {
                *result = classes[key];
            }
            if mask.iter().all(Option::is_some) {
                return Ok(mask.into_iter().flatten().collect());
            }
        }
    }
    // Even an empty input must execute the original geometry validation.
    let xy = points
        .iter()
        .zip(&mask)
        .filter(|(_, result)| result.is_none())
        .flat_map(|(&(x, y), _)| [x, y])
        .collect::<Vec<_>>();
    let exact = query(Shape::Point, &xy)?;
    check_length(&exact, xy.len() / 2)?;
    let mut exact = exact.into_iter();
    mask.into_iter()
        .map(|classified| {
            classified
                .or_else(|| exact.next().flatten())
                .ok_or_else(|| {
                    ZarrFdwError::InvalidGeometry(
                        "PostGIS returned NULL for point coverage".to_string(),
                    )
                })
        })
        .collect()
}

fn check_length(values: &[Option<bool>], expected: usize) -> ZarrFdwResult<()> {
    if values.len() != expected {
        return Err(ZarrFdwError::InvalidGeometry(format!(
            "PostGIS returned {} polygon coverage results for {expected} candidates",
            values.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn mixed_bins_classify_only_unresolved_centers_in_order() {
        let points = (0..64)
            .rev()
            .flat_map(|y| (0..64).map(move |i| (f64::from(i * 17 % 64), f64::from(y))))
            .collect::<Vec<_>>();
        let expected = points.iter().map(|&(x, _)| x <= 19.0).collect::<Vec<_>>();
        let covered = mask(&points, true, |shape, coordinates| {
            Ok(match shape {
                Shape::Envelope => coordinates
                    .chunks_exact(4)
                    .map(|bounds| {
                        if bounds[2] <= 19.0 {
                            Some(true)
                        } else if bounds[0] > 19.0 {
                            Some(false)
                        } else {
                            None
                        }
                    })
                    .collect(),
                Shape::Point => {
                    assert_eq!(coordinates.len(), 2 * 64 * 8);
                    coordinates
                        .chunks_exact(2)
                        .map(|p| Some(p[0] <= 19.0))
                        .collect()
                }
            })
        })
        .unwrap();
        assert_eq!(covered, expected);

        let all = mask(&points, true, |shape, _| {
            assert_eq!(shape, Shape::Envelope);
            Ok(vec![Some(true); BINS])
        })
        .unwrap();
        assert_eq!(all, vec![true; points.len()]);
        assert!(mask(&points, true, |_, _| Ok(vec![])).is_err());
    }

    #[test]
    fn empty_small_and_flat_batches_still_require_exact_checks() {
        for points in [vec![], vec![(1., 2.), (2., 3.)], vec![(1., 2.); 4096]] {
            let covered = mask(&points, true, |shape, xy| {
                assert_eq!(shape, Shape::Point);
                assert_eq!(xy.len(), points.len() * 2);
                Ok(vec![Some(false); points.len()])
            })
            .unwrap();
            assert_eq!(covered, vec![false; points.len()]);
        }
        assert!(mask(&[(1., 2.)], false, |_, _| Ok(vec![None])).is_err());
        assert!(mask(&[(1., 2.)], false, |_, _| Ok(vec![])).is_err());
    }
}
