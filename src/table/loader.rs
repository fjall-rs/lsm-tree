// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::Table;
use crate::{Config, TableRef, TreeId};

#[cfg(feature = "metrics")]
use crate::metrics::Metrics;

#[cfg(feature = "metrics")]
use std::sync::Arc;

/// Loads a table of a tree from disk
#[must_use]
pub struct TableLoader<'a> {
    config: &'a Config,
    tree_id: TreeId,

    #[cfg(feature = "metrics")]
    metrics: &'a Arc<Metrics>,

    table_ref: TableRef,
    pin_filter: bool,
    pin_index: bool,
}

impl<'a> TableLoader<'a> {
    pub fn new(
        config: &'a Config,
        tree_id: TreeId,
        #[cfg(feature = "metrics")] metrics: &'a Arc<Metrics>,
        table_ref: TableRef,
    ) -> Self {
        Self {
            config,
            tree_id,

            #[cfg(feature = "metrics")]
            metrics,

            table_ref,
            pin_filter: false,
            pin_index: false,
        }
    }

    /// Sets whether the filter block is kept in memory.
    ///
    /// Default = false
    pub fn pin_filter(mut self, pin: bool) -> Self {
        self.pin_filter = pin;
        self
    }

    /// Sets whether the index block is kept in memory.
    ///
    /// Default = false
    pub fn pin_index(mut self, pin: bool) -> Self {
        self.pin_index = pin;
        self
    }

    /// Opens the table file.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn recover(self) -> crate::Result<Table> {
        Table::recover(
            self.config.table_file_path(self.table_ref.id()),
            self.table_ref,
            self.tree_id,
            self.config.cache.clone(),
            self.config.descriptor_table.clone(),
            self.pin_filter,
            self.pin_index,
            #[cfg(feature = "metrics")]
            self.metrics.clone(),
        )
    }
}
