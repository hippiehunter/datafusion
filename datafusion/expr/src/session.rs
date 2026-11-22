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

//! The settings a function evaluation runs under.
//!
//! A scalar function whose result depends on a setting of the executing
//! session (`to_tsvector(text)` on `default_text_search_config`, a datetime
//! output on `DateStyle`) must read the setting when it runs: a function
//! instance that captured one session's value makes every plan that holds it
//! that session's, so a cached or shared plan answers with another
//! session's or an older value.
//!
//! `SessionProvider` is how the value reaches the function instead: the
//! embedding database resolves the settings a statement executes under once
//! and threads them into [`crate::udf::ScalarFunctionArgs::session`] at every
//! invocation. The function itself stays one stateless instance that any
//! plan of any session may hold.

use std::any::Any;
use std::fmt::Debug;

/// The settings of the statement a function evaluation belongs to.
///
/// `Send + Sync` because an `Arc<dyn SessionProvider>` is shared by every
/// evaluation of the statement, on any thread.
pub trait SessionProvider: Debug + Send + Sync {
    /// The concrete settings, for the embedding database's own functions to
    /// read through its typed accessors. A setting is read there, not through
    /// this trait, so the embedding database decides how a change made
    /// earlier in the same statement (PostgreSQL's `set_config`) is seen.
    fn as_any(&self) -> &dyn Any;
}
