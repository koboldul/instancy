use crate::communication::checked_budget::{BudgetClass, BudgetLease};
use crate::communication::checked_tasks::{CheckedFailure, CheckedTasks};
use crate::progress::timestamp::Timestamp;

pub(super) struct CheckedReporter<T> {
    points: Box<[Point<T>]>,
    in_call: bool,
    tasks: CheckedTasks,
    _storage: BudgetLease,
}

#[derive(Debug)]
struct Point<T> {
    time: Option<T>,
    held: i64,
    pending: i64,
    released_in_call: bool,
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    released_for_check: i64,
}

impl<T: Timestamp> CheckedReporter<T> {
    pub(super) fn new(tasks: &CheckedTasks, slots: usize) -> Result<Self, CheckedFailure> {
        let bytes = slots
            .checked_mul(std::mem::size_of::<Point<T>>())
            .filter(|&bytes| bytes <= isize::MAX as usize)
            .ok_or(CheckedFailure::Protocol(
                "checked capability storage overflow",
            ))?;
        let storage = tasks.budget().try_reserve(bytes, BudgetClass::Metadata)?;
        Ok(Self {
            points: (0..slots)
                .map(|_| Point {
                    time: None,
                    held: 0,
                    pending: 0,
                    released_in_call: false,
                    #[cfg(any(debug_assertions, feature = "progress-check"))]
                    released_for_check: 0,
                })
                .collect(),
            in_call: false,
            tasks: tasks.clone(),
            _storage: storage,
        })
    }

    pub(super) fn capacity(&self) -> usize {
        self.points.len()
    }

    fn find(&self, time: &T) -> Option<usize> {
        self.points
            .iter()
            .position(|point| point.time.as_ref() == Some(time))
    }

    pub(super) fn admit(&mut self, time: &T) -> Result<usize, CheckedFailure> {
        if let Some(index) = self.find(time) {
            return Ok(index);
        }
        let index = self
            .points
            .iter()
            .position(|point| point.time.is_none())
            .ok_or(CheckedFailure::Protocol(
                "checked capability timestamp limit exceeded",
            ))?;
        self.points[index].time = Some(time.clone());
        Ok(index)
    }

    pub(super) fn update(
        &mut self,
        time: &T,
        diff: i64,
        publish: bool,
        release: bool,
    ) -> Result<(), CheckedFailure> {
        if diff == 0 {
            return Ok(());
        }
        let index = if diff > 0 {
            self.admit(time)?
        } else {
            self.find(time).ok_or(CheckedFailure::Protocol(
                "release of unadmitted checked capability",
            ))?
        };
        let point = &mut self.points[index];
        let next = point.counts_after(diff, publish, release)?;
        point.set_counts(next, self.in_call && diff < 0);
        Ok(())
    }

    pub(super) fn downgrade(&mut self, old: &T, new: &T) -> Result<(), CheckedFailure> {
        let old_index = self
            .find(old)
            .filter(|&index| self.points[index].held > 0)
            .ok_or(CheckedFailure::Protocol(
                "downgrade of unheld checked capability",
            ))?;
        let new_index = self.admit(new)?;
        if old_index == new_index {
            let point = &mut self.points[old_index];
            let next = point.counts_after(0, true, true)?;
            point.set_counts(next, self.in_call);
        } else {
            let old_counts = self.points[old_index].counts_after(-1, true, true)?;
            let new_counts = self.points[new_index].counts_after(1, true, false)?;
            self.points[old_index].set_counts(old_counts, self.in_call);
            self.points[new_index].set_counts(new_counts, false);
        }
        Ok(())
    }

    pub(super) fn refuse(&self, error: CheckedFailure) {
        self.tasks.fail(error);
    }

    pub(super) fn held(&self) -> impl Iterator<Item = &T> {
        self.points
            .iter()
            .filter(|point| point.held > 0)
            .filter_map(|point| point.time.as_ref())
    }

    pub(super) fn released_in_call(&self) -> impl Iterator<Item = &T> {
        self.points
            .iter()
            .filter(|point| point.released_in_call)
            .filter_map(|point| point.time.as_ref())
    }

    pub(super) fn begin_call(&mut self, in_call: bool) {
        self.in_call = in_call;
        if !in_call {
            for point in self.points.iter_mut() {
                point.released_in_call = false;
            }
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.points.iter().all(|point| {
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            if point.released_for_check != 0 {
                return false;
            }
            point.pending == 0
        })
    }

    pub(super) fn drain(&mut self, mut visit: impl FnMut(&T, i64, i64)) {
        for point in self.points.iter_mut() {
            if let Some(time) = &point.time {
                #[cfg(any(debug_assertions, feature = "progress-check"))]
                let releases = std::mem::take(&mut point.released_for_check);
                #[cfg(not(any(debug_assertions, feature = "progress-check")))]
                let releases = 0;
                let delta = std::mem::take(&mut point.pending);
                if delta != 0 || releases != 0 {
                    visit(time, delta, releases);
                }
                // A clone or an out-of-turn release never needs a fresh slot.
                if point.held == 0 && !point.released_in_call {
                    point.time = None;
                }
            }
        }
    }
}

impl<T: Timestamp> std::fmt::Debug for CheckedReporter<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckedReporter")
            .field("points", &self.points)
            .finish()
    }
}

struct Counts {
    held: i64,
    pending: i64,
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    released: i64,
}

impl<T> Point<T> {
    fn counts_after(
        &self,
        diff: i64,
        publish: bool,
        release: bool,
    ) -> Result<Counts, CheckedFailure> {
        let invalid = CheckedFailure::Protocol("checked capability count overflow or underflow");
        let held = self
            .held
            .checked_add(diff)
            .filter(|&n| n >= 0)
            .ok_or_else(|| invalid.clone())?;
        let pending = self
            .pending
            .checked_add(if publish { diff } else { 0 })
            .ok_or_else(|| invalid.clone())?;
        #[cfg(not(any(debug_assertions, feature = "progress-check")))]
        let _ = release;
        Ok(Counts {
            held,
            pending,
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            released: self
                .released_for_check
                .checked_add(i64::from(release))
                .ok_or(invalid)?,
        })
    }

    fn set_counts(&mut self, counts: Counts, released_in_call: bool) {
        self.held = counts.held;
        self.pending = counts.pending;
        self.released_in_call |= released_in_call;
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            self.released_for_check = counts.released;
        }
    }
}
