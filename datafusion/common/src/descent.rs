// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Whether a walk over a statement's trees may go on.
//!
//! Expressions and plans are as deep as the statement they come from, and a
//! function that calls itself for their children is as deep as they are. Such
//! a function asks [`check_descent`] at each node, before it descends. A loop
//! that puts one plan on top of another asks [`check_levels`], because its
//! tree is as deep as the loop is long.
//!
//! The process that plans statements knows its stack and whether a statement
//! was cancelled, and installs the [`DescentRule`] that answers. Without one,
//! every walk goes on.
//!
//! Functions that cannot fail ([`apply`] with an infallible closure, `Clone`,
//! `Drop`, `Display`) do not ask. They take far less stack per level than the
//! rewrites that do. A rewrite without an error to report walks by
//! [`map_children`] itself, because [`transform`] asks.
//!
//! [`apply`]: crate::tree_node::TreeNode::apply
//! [`map_children`]: crate::tree_node::TreeNode::map_children
//! [`transform`]: crate::tree_node::TreeNode::transform

use std::sync::OnceLock;

use crate::Result;

/// Who decides how deep walks go and when they stop.
#[derive(Debug, Clone, Copy)]
pub struct DescentRule {
    /// Asked at each node. Its error ends the statement.
    pub step: fn() -> Result<()>,
    /// Asked before a tree of this many levels is built.
    pub levels: fn(usize) -> Result<()>,
}

static RULE: OnceLock<DescentRule> = OnceLock::new();

/// Have every walk of this process ask `rule`. The first rule stays.
pub fn install_descent_rule(rule: DescentRule) {
    RULE.get_or_init(|| rule);
}

/// Asked by a function that calls itself for the children of a node, before
/// it descends.
///
/// # Errors
///
/// The error that ends the statement: its trees are nested too deeply, or it
/// was cancelled or has run out of time.
#[inline]
pub fn check_descent() -> Result<()> {
    match RULE.get() {
        Some(rule) => (rule.step)(),
        None => Ok(()),
    }
}

/// Asked by a loop, before it puts another node on a tree of `levels` levels.
///
/// # Errors
///
/// The error that ends the statement, as for [`check_descent`].
#[inline]
pub fn check_levels(levels: usize) -> Result<()> {
    match RULE.get() {
        Some(rule) => (rule.levels)(levels),
        None => Ok(()),
    }
}
