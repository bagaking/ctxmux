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

#[cfg(test)]
mod tests {
    use rustix::{
        event::{PollFd, PollFlags, Timespec, poll},
        io::write,
        pipe::pipe,
    };

    use super::PollFdBuffer;

    #[test]
    fn reuses_empty_storage_after_original_descriptors_close() {
        let mut buffer = PollFdBuffer::default();
        let storage = {
            let (reader, writer) = pipe().unwrap();
            let mut descriptors = buffer.take();
            descriptors.push(PollFd::new(&reader, PollFlags::IN));
            assert_eq!(write(&writer, b"x").unwrap(), 1);
            assert_eq!(
                poll(&mut descriptors, Some(&Timespec::default())).unwrap(),
                1
            );
            assert_eq!(descriptors[0].revents(), PollFlags::IN);
            let storage = descriptors.as_ptr().cast::<()>();
            buffer.recycle(descriptors);
            storage
        };

        let (reader, _writer) = pipe().unwrap();
        let mut descriptors = buffer.take();
        assert_eq!(descriptors.as_ptr().cast::<()>(), storage);
        assert!(descriptors.is_empty());
        descriptors.push(PollFd::new(&reader, PollFlags::IN));
        assert_eq!(
            poll(&mut descriptors, Some(&Timespec::default())).unwrap(),
            0
        );
        assert!(descriptors[0].revents().is_empty());
    }
}
