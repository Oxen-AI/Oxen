use crate::constants::{DEFAULT_PAGE_NUM, DEFAULT_PAGE_SIZE};
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PaginateOpts {
    pub page_num: usize,
    pub page_size: usize,
}

impl PaginateOpts {
    /// How many entries come before this page. A page number past any listing's end saturates.
    pub(crate) fn skip(&self) -> usize {
        self.page_num
            .saturating_sub(1)
            .saturating_mul(self.page_size)
    }
}

// Add default values
impl Default for PaginateOpts {
    fn default() -> Self {
        PaginateOpts {
            page_num: DEFAULT_PAGE_NUM,
            page_size: DEFAULT_PAGE_SIZE,
        }
    }
}
