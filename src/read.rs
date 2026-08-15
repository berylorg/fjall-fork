// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::{marker::PhantomData, ops::Bound};

/// One finite pair of owned encoded range endpoints.
///
/// Both endpoints must be bounded, nonempty, and ordered. The originating database's configured
/// endpoint ceiling is checked later by [`crate::Snapshot::cursor`] before storage cursor
/// construction.
#[must_use = "an owned range must be consumed by Snapshot::cursor or explicitly dropped"]
pub struct OwnedRange {
    bounds: (Bound<Box<[u8]>>, Bound<Box<[u8]>>),
}

impl OwnedRange {
    /// Creates a finite owned range while preserving inclusive or exclusive endpoint semantics.
    ///
    /// # Errors
    ///
    /// Returns an error when either endpoint is unbounded or empty, the lower endpoint is greater
    /// than the upper endpoint, or the combined endpoint extent cannot be represented.
    pub fn new(start: Bound<Box<[u8]>>, end: Bound<Box<[u8]>>) -> crate::Result<Self> {
        fn endpoint<'a>(
            bound: &'a Bound<Box<[u8]>>,
            side: &'static str,
        ) -> crate::Result<&'a [u8]> {
            match bound {
                Bound::Included(endpoint) | Bound::Excluded(endpoint) => {
                    if endpoint.is_empty() {
                        return Err(crate::Error::invalid_range(side));
                    }
                    if endpoint.len() > usize::from(u16::MAX) {
                        return Err(crate::Error::invalid_range(
                            "the finite range endpoint exceeds the storage key format",
                        ));
                    }
                    Ok(endpoint)
                }
                Bound::Unbounded => Err(crate::Error::invalid_range(side)),
            }
        }

        let lower = endpoint(
            &start,
            "the finite range lower endpoint is missing or empty",
        )?;
        let upper = endpoint(&end, "the finite range upper endpoint is missing or empty")?;
        if lower > upper {
            return Err(crate::Error::invalid_range(
                "the finite range lower endpoint exceeds its upper endpoint",
            ));
        }
        let _combined_endpoint_bytes = lower.len().checked_add(upper.len()).ok_or_else(|| {
            crate::Error::invalid_range("the finite range endpoint extent overflows")
        })?;

        Ok(Self {
            bounds: (start, end),
        })
    }

    pub(crate) fn bounds(&self) -> &(Bound<Box<[u8]>>, Bound<Box<[u8]>>) {
        &self.bounds
    }

    pub(crate) fn into_bounds(self) -> (Bound<Box<[u8]>>, Bound<Box<[u8]>>) {
        self.bounds
    }
}

/// One snapshot-bound point selection whose metadata can be checked before value acquisition.
///
/// The selection is intentionally not cloneable. [`PointRead::acquire`] consumes the exact
/// selected record and never repeats its lookup.
///
/// ```compile_fail
/// fn cannot_clone(point: fjall::PointRead<'_>) {
///     let _second = point.clone();
/// }
/// ```
#[must_use = "a point selection must be inspected, acquired, or explicitly dropped"]
pub struct PointRead<'origin> {
    inner: lsm_tree::PointRead,
    origin: PhantomData<(&'origin crate::Snapshot, &'origin crate::Keyspace)>,
}

impl<'origin> PointRead<'origin> {
    pub(crate) fn from_storage(inner: lsm_tree::PointRead) -> Self {
        Self {
            inner,
            origin: PhantomData,
        }
    }

    /// Borrows the exact selected encoded key without acquiring its stored value.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.inner.key()
    }

    /// Returns the exact stored value length without acquiring a separated value.
    #[must_use]
    pub fn stored_value_len(&self) -> u32 {
        self.inner.stored_value_len()
    }

    /// Acquires the exact selected key and value without another lookup.
    ///
    /// # Errors
    ///
    /// Returns the direct policy, corruption, integrity, I/O, or decompression failure surfaced
    /// while acquiring this selection.
    pub fn acquire(self) -> crate::Result<KvPair<'origin>> {
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_read_acquisition().map_err(crate::Error::io)?;

        self.inner
            .acquire()
            .map(|pair| KvPair::from_storage(pair, None))
            .map_err(crate::Error::from_storage_read)
    }
}

/// One acquired snapshot-visible key and value.
///
/// The bytes remain owned by the storage selection and are exposed only as borrowed slices. A pair
/// acquired from a cursor retains that cursor's mutable loan until this value is dropped.
#[must_use = "an acquired pair must be consumed or explicitly dropped"]
pub struct KvPair<'loan> {
    key: lsm_tree::Slice,
    value: lsm_tree::Slice,
    cursor_loan: Option<CursorLoan<'loan>>,
}

impl<'loan> KvPair<'loan> {
    fn from_storage(
        (key, value): lsm_tree::KvPair,
        cursor_loan: Option<CursorLoan<'loan>>,
    ) -> Self {
        Self {
            key,
            value,
            cursor_loan,
        }
    }

    /// Borrows the acquired encoded key.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Borrows the acquired stored value.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        &self.value
    }
}

impl Drop for KvPair<'_> {
    fn drop(&mut self) {
        let _ = self.cursor_loan.take();
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum CursorState {
    Ready,
    Loaned,
    Terminal,
}

struct CursorLoan<'cursor>(&'cursor mut CursorState);

impl Drop for CursorLoan<'_> {
    fn drop(&mut self) {
        *self.0 = CursorState::Ready;
    }
}

/// One snapshot-bound, metadata-first, double-ended cursor.
///
/// A cursor deliberately does not implement [`Iterator`]. Each advance lends its sole current
/// record, and an acquired pair keeps that mutable loan until it is dropped.
///
/// ```compile_fail
/// fn cannot_collect(cursor: fjall::Cursor<'_>) {
///     let _: Vec<_> = cursor.collect();
/// }
/// ```
///
/// ```compile_fail
/// fn cannot_advance_while_pair(cursor: &mut fjall::Cursor<'_>) -> fjall::Result<()> {
///     let current = cursor.next()?.expect("fixture has one record");
///     let _pair = current.acquire()?;
///     let _next = cursor.next()?;
///     Ok(())
/// }
/// ```
#[must_use = "a cursor must be advanced or explicitly dropped"]
pub struct Cursor<'origin> {
    inner: lsm_tree::Cursor,
    state: CursorState,
    origin: PhantomData<(&'origin crate::Snapshot, &'origin crate::Keyspace)>,
}

impl<'origin> Cursor<'origin> {
    pub(crate) fn from_storage(inner: lsm_tree::Cursor) -> Self {
        Self {
            inner,
            state: CursorState::Ready,
            origin: PhantomData,
        }
    }

    fn advance(&mut self, reverse: bool) -> crate::Result<Option<CurrentRecord<'_>>> {
        let Self { inner, state, .. } = self;
        if *state != CursorState::Ready {
            return Err(crate::Error::cursor_terminated());
        }

        let selected = if reverse {
            inner.next_back()
        } else {
            inner.next()
        };
        match selected {
            Ok(Some(inner)) => Ok(Some(CurrentRecord { inner, state })),
            Ok(None) => Ok(None),
            Err(error) => {
                *state = CursorState::Terminal;
                Err(crate::Error::from_storage_read(error))
            }
        }
    }

    /// Advances from the front and lends the new current record.
    ///
    /// Dropping an unacquired current record permits a later advance. A selection or acquisition
    /// failure permanently terminalizes both cursor directions.
    ///
    /// # Errors
    ///
    /// Returns the exact mapped read failure surfaced while selecting the next record, or a
    /// terminal-cursor error after an earlier selection or acquisition failure.
    #[expect(
        clippy::should_implement_trait,
        reason = "the one-current-record cursor deliberately cannot implement Iterator"
    )]
    pub fn next(&mut self) -> crate::Result<Option<CurrentRecord<'_>>> {
        self.advance(false)
    }

    /// Advances from the back and lends the new current record.
    ///
    /// Dropping an unacquired current record permits a later advance. A selection or acquisition
    /// failure permanently terminalizes both cursor directions.
    ///
    /// # Errors
    ///
    /// Returns the exact mapped read failure surfaced while selecting the next record, or a
    /// terminal-cursor error after an earlier selection or acquisition failure.
    pub fn next_back(&mut self) -> crate::Result<Option<CurrentRecord<'_>>> {
        self.advance(true)
    }
}

/// A loan of one cursor-owned current record.
///
/// Its mutable cursor borrow prevents another advance until this loan is acquired or dropped.
#[must_use = "a current record must be inspected, acquired, or explicitly dropped"]
pub struct CurrentRecord<'cursor> {
    inner: lsm_tree::CurrentRecord<'cursor>,
    state: &'cursor mut CursorState,
}

impl<'cursor> CurrentRecord<'cursor> {
    /// Borrows the exact current encoded key without acquiring its stored value.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.inner.key()
    }

    /// Returns the exact current stored value length without acquiring a separated value.
    #[must_use]
    pub fn stored_value_len(&self) -> u32 {
        self.inner.stored_value_len()
    }

    /// Consumes this current-record loan and acquires its exact key and value.
    ///
    /// A successful pair retains the cursor loan until dropped. A failed acquisition permanently
    /// terminalizes the cursor.
    ///
    /// # Errors
    ///
    /// Returns the direct policy, corruption, integrity, I/O, or decompression failure surfaced
    /// while acquiring this selected record.
    pub fn acquire(self) -> crate::Result<KvPair<'cursor>> {
        let Self { inner, state } = self;
        #[cfg(feature = "test-faults")]
        if let Err(error) = crate::test_faults::maybe_fail_read_acquisition() {
            *state = CursorState::Terminal;
            return Err(crate::Error::io(error));
        }

        match inner.acquire() {
            Ok(pair) => {
                *state = CursorState::Loaned;
                Ok(KvPair::from_storage(pair, Some(CursorLoan(state))))
            }
            Err(error) => {
                *state = CursorState::Terminal;
                Err(crate::Error::from_storage_read(error))
            }
        }
    }
}
