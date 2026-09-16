// Copyright © SurrealDB Ltd
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Buffered transactions with bounded read-ahead and an atomic IndexedDB write flush.
//! Each read page uses a short-lived read transaction. Flush batches share one
//! native transaction and await only IndexedDB requests to keep it alive.

use crate::err::Error;
use crate::kv::Convert;
use crate::kv::Key;
use crate::kv::Val;
use crate::sp::Operation;
use crate::sp::Savepoint;
use rexie::Direction;
use rexie::KeyRange;
use rexie::Rexie;
use rexie::Store;
use rexie::TransactionMode;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::rc::Rc;

#[derive(Clone, Debug)]
pub(crate) enum Buffered {
	Set(Val),
	Del,
}

struct ReadPage {
	start: Key,
	end: Option<Key>,
	rows: BTreeMap<Key, Val>,
}

/// Buffered writes committed together in one native IndexedDB transaction.
pub struct Transaction {
	reads: RefCell<VecDeque<ReadPage>>,
	pub(crate) done: bool,
	pub(crate) write: bool,
	/// Shared reference to the Rexie database for opening new IDB transactions.
	pub(crate) db: Rc<Rexie>,
	/// Buffered mutations: key -> Set(val) | Del
	pub(crate) buffer: BTreeMap<Key, Buffered>,
	pub(crate) savepoints: Vec<Savepoint>,
	pub(crate) operations: Vec<Operation>,
}

impl Transaction {
	pub(crate) fn new(db: Rc<Rexie>, write: bool) -> Transaction {
		Transaction {
			reads: RefCell::default(),
			done: false,
			write,
			db,
			buffer: BTreeMap::new(),
			savepoints: Vec::new(),
			operations: Vec::new(),
		}
	}

	pub fn closed(&self) -> bool {
		self.done
	}

	/// Open a fresh read-only IDB store for a single read request.
	fn fresh_read_store(&self) -> Result<Store, Error> {
		let tx =
			self.db.transaction(&["kv"], TransactionMode::ReadOnly).map_err(|_| Error::TxError)?;
		tx.store("kv").map_err(|_| Error::TxError)
	}

	/// Read a key, checking the write buffer first.
	async fn buffered_get(&self, key: &Key) -> Result<Option<Val>, Error> {
		match self.buffer.get(key) {
			Some(Buffered::Set(v)) => Ok(Some(v.clone())),
			Some(Buffered::Del) => Ok(None),
			None => {
				for page in self.reads.borrow().iter().rev() {
					if key >= &page.start && page.end.as_ref().is_none_or(|end| key <= end) {
						return Ok(page.rows.get(key).cloned());
					}
				}
				let store = self.fresh_read_store()?;
				let range = KeyRange::lower_bound(&key.clone().convert(), None)
					.map_err(|e| Error::IndexedDbError(e.to_string()))?;
				// Enqueue both requests before yielding so they share one IDB snapshot.
				let (keys, values) = futures::try_join!(
					store.get_all_keys(Some(range.clone()), Some(64)),
					store.get_all(Some(range), Some(64)),
				)?;
				let rows: BTreeMap<Key, Val> = keys.into_iter().zip(values)
					.map(|(k, v)| (k.convert(), v.convert())).collect();
				let end = (rows.len() == 64).then(|| rows.last_key_value().unwrap().0.clone());
				let result = rows.get(key).cloned();
				let mut reads = self.reads.borrow_mut();
				if reads.len() == 8 { reads.pop_front(); }
				reads.push_back(ReadPage { start: key.clone(), end, rows });
				Ok(result)
			}
		}
	}

	// ------------------------------------------------------------------
	// Transaction lifecycle
	// ------------------------------------------------------------------

	pub async fn cancel(&mut self) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		self.done = true;
		self.buffer.clear();
		Ok(())
	}

	/// Flush writes in batches of 256 within one atomic IndexedDB transaction.
	pub async fn commit(&mut self) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		self.done = true;

		if self.buffer.is_empty() {
			return Ok(());
		}

		let flush_tx =
			self.db.transaction(&["kv"], TransactionMode::ReadWrite).map_err(|_| Error::TxError)?;
		let flush_store = flush_tx.store("kv").map_err(|_| Error::TxError)?;

		let mut batch = Vec::with_capacity(256);
		for (key, op) in std::mem::take(&mut self.buffer) {
			match op {
				Buffered::Set(value) => {
					batch.push((value.convert(), Some(key.convert())));
					if batch.len() == 256 {
						flush_store.put_all(batch.drain(..)).await?;
					}
				}
				Buffered::Del => {
					if !batch.is_empty() { flush_store.put_all(batch.drain(..)).await?; }
					flush_store.delete(key.convert()).await?;
				}
			}
		}
		if !batch.is_empty() { flush_store.put_all(batch.into_iter()).await?; }

		// Wait for the IDB transaction to durably commit everything.
		flush_tx.done().await?;

		Ok(())
	}

	// ------------------------------------------------------------------
	// Reads
	// ------------------------------------------------------------------

	pub async fn exists(&self, key: Key) -> Result<bool, Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		Ok(self.buffered_get(&key).await?.is_some())
	}

	pub async fn get(&self, key: Key) -> Result<Option<Val>, Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		self.buffered_get(&key).await
	}

	// ------------------------------------------------------------------
	// Writes (buffered)
	// ------------------------------------------------------------------

	pub async fn set(&mut self, key: Key, val: Val) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		if !self.savepoints.is_empty() || !self.operations.is_empty() {
			match self.buffered_get(&key).await? {
				Some(existing_val) => {
					self.operations.push(Operation::RestoreValue(key.clone(), existing_val));
				}
				None => {
					self.operations.push(Operation::DeleteKey(key.clone()));
				}
			}
		}
		self.buffer.insert(key, Buffered::Set(val));
		Ok(())
	}

	pub async fn put(&mut self, key: Key, val: Val) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		match self.buffered_get(&key).await? {
			None => self.set(key, val).await,
			_ => Err(Error::KeyAlreadyExists),
		}
	}

	pub async fn putc(&mut self, key: Key, val: Val, chk: Option<Val>) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		match (self.buffered_get(&key).await?, chk) {
			(Some(v), Some(w)) if v == w => self.set(key, val).await,
			(None, None) => self.set(key, val).await,
			_ => Err(Error::ValNotExpectedValue),
		}
	}

	pub async fn del(&mut self, key: Key) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		if !self.savepoints.is_empty() || !self.operations.is_empty() {
			if let Some(existing_val) = self.buffered_get(&key).await? {
				self.operations.push(Operation::RestoreDeleted(key.clone(), existing_val));
			}
		}
		self.buffer.insert(key, Buffered::Del);
		Ok(())
	}

	pub async fn delc(&mut self, key: Key, chk: Option<Val>) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		match (self.buffered_get(&key).await?, chk) {
			(Some(v), Some(w)) if v == w => self.del(key).await,
			(None, None) => self.del(key).await,
			_ => Err(Error::ValNotExpectedValue),
		}
	}

	// ------------------------------------------------------------------
	// Range operations – merge IDB results with the write buffer
	// ------------------------------------------------------------------

	pub async fn keys(&self, rng: Range<Key>, limit: u32) -> Result<Vec<Key>, Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		let Range {
			start,
			end,
		} = rng;
		let dir = Some(Direction::Next);
		let kr =
			KeyRange::bound(&start.clone().convert(), &end.clone().convert(), None, Some(true));
		let kr = kr.map_err(|e| Error::IndexedDbError(e.to_string()))?;

		let store = self.fresh_read_store()?;
		let idb_results = store.scan(Some(kr), Some(limit), None, dir).await?;

		let mut merged: BTreeMap<Key, ()> = BTreeMap::new();
		for (k, _) in idb_results {
			let key: Key = k.convert();
			match self.buffer.get(&key) {
				Some(Buffered::Del) => {}
				_ => {
					merged.insert(key, ());
				}
			}
		}
		for (key, op) in self.buffer.range(start..end) {
			match op {
				Buffered::Set(_) => {
					merged.insert(key.clone(), ());
				}
				Buffered::Del => {
					merged.remove(key);
				}
			}
		}

		let res: Vec<Key> = merged.into_keys().take(limit as usize).collect();
		Ok(res)
	}

	pub async fn keysr(&self, rng: Range<Key>, limit: u32) -> Result<Vec<Key>, Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		let Range {
			start,
			end,
		} = rng;
		let dir = Some(Direction::Prev);
		let kr =
			KeyRange::bound(&end.clone().convert(), &start.clone().convert(), None, Some(true));
		let kr = kr.map_err(|e| Error::IndexedDbError(e.to_string()))?;

		let store = self.fresh_read_store()?;
		let idb_results = store.scan(Some(kr), Some(limit), None, dir).await?;

		let mut merged: BTreeMap<Key, ()> = BTreeMap::new();
		for (k, _) in idb_results {
			let key: Key = k.convert();
			match self.buffer.get(&key) {
				Some(Buffered::Del) => {}
				_ => {
					merged.insert(key, ());
				}
			}
		}
		for (key, op) in self.buffer.range(start..end) {
			match op {
				Buffered::Set(_) => {
					merged.insert(key.clone(), ());
				}
				Buffered::Del => {
					merged.remove(key);
				}
			}
		}

		let res: Vec<Key> = merged.into_keys().rev().take(limit as usize).collect();
		Ok(res)
	}

	pub async fn scan(&self, rng: Range<Key>, limit: u32) -> Result<Vec<(Key, Val)>, Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		let Range {
			start,
			end,
		} = rng;
		let kr = KeyRange::bound(&start.clone().convert(), &end.clone().convert(), None, Some(true))
			.map_err(|e| Error::IndexedDbError(e.to_string()))?;
		let store = self.fresh_read_store()?;
		let (keys, values) = futures::try_join!(
			store.get_all_keys(Some(kr.clone()), Some(limit)),
			store.get_all(Some(kr), Some(limit)),
		)?;
		let idb_results = keys.into_iter().zip(values);

		let mut merged: BTreeMap<Key, Val> = BTreeMap::new();
		for (k, v) in idb_results {
			let key: Key = k.convert();
			let val: Val = v.convert();
			match self.buffer.get(&key) {
				Some(Buffered::Del) => {}
				Some(Buffered::Set(bv)) => {
					merged.insert(key, bv.clone());
				}
				None => {
					merged.insert(key, val);
				}
			}
		}
		for (key, op) in self.buffer.range(start..end) {
			match op {
				Buffered::Set(v) => {
					merged.insert(key.clone(), v.clone());
				}
				Buffered::Del => {
					merged.remove(key);
				}
			}
		}

		let res: Vec<(Key, Val)> = merged.into_iter().take(limit as usize).collect();
		Ok(res)
	}

	pub async fn scanr(&self, rng: Range<Key>, limit: u32) -> Result<Vec<(Key, Val)>, Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		let Range {
			start,
			end,
		} = rng;
		let dir = Some(Direction::Prev);
		let kr =
			KeyRange::bound(&end.clone().convert(), &start.clone().convert(), None, Some(true));
		let kr = kr.map_err(|e| Error::IndexedDbError(e.to_string()))?;

		let store = self.fresh_read_store()?;
		let idb_results = store.scan(Some(kr), Some(limit), None, dir).await?;

		let mut merged: BTreeMap<Key, Val> = BTreeMap::new();
		for (k, v) in idb_results {
			let key: Key = k.convert();
			let val: Val = v.convert();
			match self.buffer.get(&key) {
				Some(Buffered::Del) => {}
				Some(Buffered::Set(bv)) => {
					merged.insert(key, bv.clone());
				}
				None => {
					merged.insert(key, val);
				}
			}
		}
		for (key, op) in self.buffer.range(start..end) {
			match op {
				Buffered::Set(v) => {
					merged.insert(key.clone(), v.clone());
				}
				Buffered::Del => {
					merged.remove(key);
				}
			}
		}

		let res: Vec<(Key, Val)> = merged.into_iter().rev().take(limit as usize).collect();
		Ok(res)
	}

	// ------------------------------------------------------------------
	// Savepoints
	// ------------------------------------------------------------------

	pub async fn set_savepoint(&mut self) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		self.savepoints.push(Savepoint {
			operations: std::mem::take(&mut self.operations),
		});
		Ok(())
	}

	/// Rollback to the most recent savepoint by replaying undo operations
	/// against the in-memory buffer. No IDB calls needed.
	pub async fn rollback_to_savepoint(&mut self) -> Result<(), Error> {
		if self.done {
			return Err(Error::TxClosed);
		}
		if !self.write {
			return Err(Error::TxNotWritable);
		}
		if self.savepoints.is_empty() {
			return Err(Error::NoSavepoint);
		}
		let savepoint = self.savepoints.pop().unwrap();
		for op in self.operations.iter().rev() {
			match op {
				Operation::DeleteKey(key) => {
					self.buffer.remove(key);
				}
				Operation::RestoreValue(key, val) => {
					self.buffer.insert(key.clone(), Buffered::Set(val.clone()));
				}
				Operation::RestoreDeleted(key, val) => {
					self.buffer.insert(key.clone(), Buffered::Set(val.clone()));
				}
			}
		}
		self.operations = savepoint.operations;
		Ok(())
	}
}
