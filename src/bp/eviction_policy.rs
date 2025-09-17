use std::sync::atomic::{AtomicU64, Ordering};

use crate::bp::buffer_frame::BufferFrame;



pub const INITIAL_COUNTER: u64 = 1;
static LRU_COUNTER: AtomicU64 = AtomicU64::new(INITIAL_COUNTER);


pub trait EvictionPolicy: Send + Sync {
    fn new() -> Self;

    fn score(&self, frame: &BufferFrame) -> u64
    where
        Self: Sized;
    fn update(&mut self);
    fn reset(&mut self);
}

pub struct DummyEvictionPolicy;

impl EvictionPolicy for DummyEvictionPolicy {
    fn new() -> Self {
        Self
    }

    fn score(&self, _frame: &BufferFrame) -> u64 {
        0
    }

    fn update(&mut self) {}

    fn reset(&mut self) {}
}

pub struct LRUEvictionPolicy {
    pub score: u64,
}

impl EvictionPolicy for LRUEvictionPolicy {
    fn new() -> Self {
        Self { score: INITIAL_COUNTER }
    }

    fn score(&self, _: &BufferFrame) -> u64 
    where 
        Self: Sized,
    {
        self.score
    }

    fn update(&mut self) {
        self.score = LRU_COUNTER.fetch_add(1, Ordering::AcqRel)
    }

    fn reset(&mut self) {
        self.score = INITIAL_COUNTER;
    }
}

