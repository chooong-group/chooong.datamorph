//! Depth and node limits for a single JSON value.

pub const MAX_JSON_DEPTH: usize = 64;
pub const MAX_JSON_NODES: usize = 1_000_000;

pub struct JsonStructureBudget {
    max_depth: usize,
    remaining: usize,
}

impl JsonStructureBudget {
    pub fn new(max_depth: usize, max_nodes: usize) -> Self {
        Self {
            max_depth,
            remaining: max_nodes,
        }
    }

    /// Admit a value at the given depth. The root has depth zero, and object
    /// member names are not nodes. An empty container needs no deeper visit.
    pub fn visit(&mut self, depth: usize) -> bool {
        if depth > self.max_depth || self.remaining == 0 {
            return false;
        }
        self.remaining -= 1;
        true
    }
}
