//! Raw block device I/O for owfs: direct (cache-bypassing) device access and
//! a submission/completion queue engine with io_uring and portable backends.
//! Shared by chunk servers (chunk storage) and the metadata service (journal).

pub mod blockdev;
pub mod ioq;
