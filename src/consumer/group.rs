use std::io::Result;
use std::path::{Path, PathBuf};

use super::offset::OffsetStore;

#[derive(Debug)]
pub struct ConsumerGroup {
    store: OffsetStore,
    group: String,
    topic: String,
    next_offset: u64,
}

impl ConsumerGroup {
    pub fn open(root: &Path, group: impl Into<String>, topic: impl Into<String>) -> Result<Self> {
        let store = OffsetStore::open(root)?;
        let group = group.into();
        let topic = topic.into();
        let next_offset = store.load(&group, &topic)?;
        Ok(Self {
            store,
            group,
            topic,
            next_offset,
        })
    }

    pub fn root_offset_store(&self) -> &OffsetStore {
        &self.store
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn set_next_offset(&mut self, next_offset: u64) {
        self.next_offset = next_offset;
    }

    pub fn advance(&mut self, next_offset: u64) {
        self.next_offset = next_offset;
    }

    pub fn group(&self) -> &str {
        &self.group
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn offset_path(&self) -> Result<PathBuf> {
        self.store.offset_path(&self.group, &self.topic)
    }

    /// Commit after processing the records preceding this next offset.
    pub fn commit(&self) -> Result<()> {
        self.store
            .commit(&self.group, &self.topic, self.next_offset)
    }

    pub fn commit_offset(&self, next_offset: u64) -> Result<()> {
        self.store.commit(&self.group, &self.topic, next_offset)
    }

    pub fn committed(&self) -> Result<u64> {
        self.store.load(&self.group, &self.topic)
    }
}
