use rustix::event::PollFd;

/// Backing storage for a Native owner's borrowed poll descriptors.
///
/// The retained vector is always empty. Borrowed descriptors live only in the
/// vector taken for the current poll turn.
#[derive(Default)]
pub struct PollFdBuffer {
    empty: Vec<PollFd<'static>>,
}

impl PollFdBuffer {
    /// Take the allocation for a new set of borrowed descriptors.
    #[must_use]
    pub fn take<'fd>(&mut self) -> Vec<PollFd<'fd>> {
        std::mem::take::<Vec<PollFd<'static>>>(&mut self.empty)
    }

    /// Drop all descriptor borrows and keep just the allocation.
    #[allow(unsafe_code)]
    pub fn recycle(&mut self, mut descriptors: Vec<PollFd<'_>>) {
        descriptors.clear();
        let (storage, _, capacity) = descriptors.into_raw_parts();
        // SAFETY: The old vector has been consumed and its length is zero.
        // PollFd's layout is independent of its lifetime. We retain the same
        // allocation and capacity with no initialized descriptors to reborrow.
        self.empty = unsafe { Vec::from_raw_parts(storage.cast(), 0, capacity) };
    }
}
