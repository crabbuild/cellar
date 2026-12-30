// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A file that is uploaded while it is being written.

use crate::error::{Error, Result};
use tokio::sync::mpsc;

struct Chunk {
    bytes: Vec<u8>,
    last: bool,
}

/// The upload's end of a file that a [`FilePartsWriter`] writes.
pub struct FileParts {
    chunks: mpsc::Receiver<Chunk>,
    /// Received, and not handed out yet.
    ready: Vec<u8>,
    complete: bool,
    size_bound: u64,
}

impl FileParts {
    /// A file of about `size_bound` bytes at most.
    pub fn new(size_bound: u64) -> (FilePartsWriter, Self) {
        let (send, chunks) = mpsc::channel(1);
        let parts = Self {
            chunks,
            ready: Vec::new(),
            complete: false,
            size_bound,
        };
        (FilePartsWriter { chunks: send }, parts)
    }

    /// About how large the file can become. An upload picks its part size from
    /// it before the size is known.
    pub fn size_bound(&self) -> u64 {
        self.size_bound
    }

    /// The next `size` bytes. They are fewer only at the end of the file, and
    /// none after it. An error says that the writer stopped before the end.
    pub async fn next(&mut self, size: usize) -> Result<Vec<u8>> {
        while self.ready.len() < size && !self.complete {
            let Some(chunk) = self.chunks.recv().await else {
                return Err(Error::Other("the writer of an upload stopped early".into()));
            };
            self.complete = chunk.last;
            if self.ready.is_empty() {
                self.ready = chunk.bytes;
            } else {
                self.ready.extend_from_slice(&chunk.bytes);
            }
        }
        let rest = self.ready.split_off(self.ready.len().min(size));
        Ok(std::mem::replace(&mut self.ready, rest))
    }
}

/// The writer's end of a file that is uploaded meanwhile. Only
/// [`Self::write_last`] completes the file.
pub struct FilePartsWriter {
    chunks: mpsc::Sender<Chunk>,
}

impl FilePartsWriter {
    /// Hands over the next bytes, and waits while the upload is one such piece
    /// behind. False says that the upload has ended, so nobody needs them.
    pub async fn write(&self, bytes: Vec<u8>) -> bool {
        self.send(bytes, false).await
    }

    /// Hands over the end of the file, like [`Self::write`].
    pub async fn write_last(self, bytes: Vec<u8>) -> bool {
        self.send(bytes, true).await
    }

    async fn send(&self, bytes: Vec<u8>, last: bool) -> bool {
        self.chunks.send(Chunk { bytes, last }).await.is_ok()
    }
}
