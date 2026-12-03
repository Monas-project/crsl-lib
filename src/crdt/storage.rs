use crate::crdt::error::{CrdtError, Result};
use crate::crdt::operation::{Operation, OperationType};
use crate::storage::{BatchError, LeveldbBatchGuard, SharedLeveldb, SharedLeveldbAccess};
use bincode;
use rusty_leveldb::LdbIterator;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use ulid::Ulid;

// Legacy records start with the bincode string length (26) of a ULID.
// A distinct versioned envelope prevents truncated new metadata from ever
// being accepted as a legacy operation with default policy metadata.
const OPERATION_V1: &[u8] = b"CRSLop\x01";

/// LevelDB namespace for operation bodies: `0x01 | ulid`.
const OPERATION_KEY_PREFIX: u8 = 0x01;
/// LevelDB namespace for the per-genesis index: `0x02 | bincode(genesis) | ulid`.
/// bincode output is self-delimiting, so one genesis never matches as a prefix of another.
const OPERATION_GENESIS_INDEX_PREFIX: u8 = 0x02;
const ULID_LEN: usize = 16;
type LegacyOperation<ContentId, T> = (
    Ulid,
    ContentId,
    OperationType<T>,
    u64,
    String,
    Vec<ContentId>,
    Option<u64>,
);

/// Abstraction over the persistent storage used by `CrdtState`.
pub trait OperationStorage<ContentId, T>: Send + Sync {
    fn save_operation(&self, op: &Operation<ContentId, T>) -> Result<()>;
    fn load_operations(&self, genesis: &ContentId) -> Result<Vec<Operation<ContentId, T>>>;
    fn get_operation(&self, op_id: &Ulid) -> Result<Option<Operation<ContentId, T>>>;
    fn delete_operation(&self, op_id: &Ulid) -> Result<()>;
    fn begin_batch(&self) -> std::result::Result<LeveldbBatchGuard<'_>, BatchError> {
        Err(BatchError::Unsupported)
    }
}

/// LevelDB-backed implementation of [`OperationStorage`].
///
/// Reads legacy unversioned bincode operations and versioned records carrying
/// node metadata. New writes use the versioned format; older library versions
/// cannot read them. Invalid records are errors, never silently skipped.
#[derive(Clone)]
pub struct LeveldbStorage<ContentId, T> {
    shared: Arc<SharedLeveldb>,
    _marker: PhantomData<(ContentId, T)>,
}

impl<ContentId, T> LeveldbStorage<ContentId, T> {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let shared = SharedLeveldb::open(path).map_err(CrdtError::Storage)?;
        Ok(Self::new(shared))
    }

    pub fn new(shared: Arc<SharedLeveldb>) -> Self {
        Self {
            shared,
            _marker: PhantomData,
        }
    }

    /// Builds the LevelDB key for an operation body.
    fn make_key(id: &Ulid) -> Vec<u8> {
        let mut key = Vec::with_capacity(1 + ULID_LEN);
        key.push(OPERATION_KEY_PREFIX);
        key.extend_from_slice(id.to_bytes().as_ref());
        key
    }

    fn genesis_index_prefix(genesis: &ContentId) -> Result<Vec<u8>>
    where
        ContentId: serde::Serialize,
    {
        let mut prefix = vec![OPERATION_GENESIS_INDEX_PREFIX];
        prefix.extend(bincode::serde::encode_to_vec(
            genesis,
            bincode::config::standard(),
        )?);
        Ok(prefix)
    }

    fn genesis_index_key(genesis: &ContentId, id: &Ulid) -> Result<Vec<u8>>
    where
        ContentId: serde::Serialize,
    {
        let mut key = Self::genesis_index_prefix(genesis)?;
        key.extend_from_slice(id.to_bytes().as_ref());
        Ok(key)
    }

    /// Operation ids indexed under `genesis`, in ascending ULID order.
    fn indexed_operation_ids(&self, genesis: &ContentId) -> Result<Vec<Ulid>>
    where
        ContentId: serde::Serialize,
    {
        let prefix = Self::genesis_index_prefix(genesis)?;
        let mut iter = self.shared.db().new_iter().map_err(CrdtError::Storage)?;
        iter.seek(&prefix);
        let mut ids = Vec::new();
        while let Some((key, _)) = iter.current() {
            let Some(id_bytes) = key.strip_prefix(prefix.as_slice()) else {
                break;
            };
            let id_bytes: [u8; ULID_LEN] = id_bytes
                .try_into()
                .map_err(|_| CrdtError::Internal("Malformed operation genesis index key".into()))?;
            ids.push(Ulid::from_bytes(id_bytes));
            iter.advance();
        }
        Ok(ids)
    }

    /// Serialises an operation into the binary format persisted in LevelDB.
    fn encode_operation(op: &Operation<ContentId, T>) -> Result<Vec<u8>>
    where
        ContentId: serde::Serialize,
        T: serde::Serialize,
    {
        let mut value = OPERATION_V1.to_vec();
        value.extend(bincode::serde::encode_to_vec(
            op,
            bincode::config::standard(),
        )?);
        Ok(value)
    }

    fn decode_operation(raw: &[u8]) -> Result<Operation<ContentId, T>>
    where
        ContentId: for<'de> serde::Deserialize<'de>,
        T: for<'de> serde::Deserialize<'de>,
    {
        let (op, consumed, expected) = if let Some(body) = raw.strip_prefix(OPERATION_V1) {
            let (op, consumed) =
                bincode::serde::decode_from_slice(body, bincode::config::standard())?;
            (op, consumed, body.len())
        } else if raw.first() == Some(&26) {
            let ((id, genesis, kind, timestamp, author, parents, node_timestamp), consumed) =
                bincode::serde::decode_from_slice::<LegacyOperation<ContentId, T>, _>(
                    raw,
                    bincode::config::standard(),
                )?;
            (
                Operation {
                    id,
                    genesis,
                    kind,
                    timestamp,
                    author,
                    parents,
                    node_timestamp,
                    node_metadata: None,
                },
                consumed,
                raw.len(),
            )
        } else {
            return Err(CrdtError::Internal(
                "Unknown operation storage format".into(),
            ));
        };
        if consumed != expected {
            return Err(CrdtError::Internal(
                "Trailing bytes in stored operation".into(),
            ));
        }
        Ok(op)
    }
}

impl<ContentId, T> SharedLeveldbAccess for LeveldbStorage<ContentId, T> {
    fn shared_leveldb(&self) -> Option<Arc<SharedLeveldb>> {
        Some(self.shared.clone())
    }
}

impl<ContentId, T> OperationStorage<ContentId, T> for LeveldbStorage<ContentId, T>
where
    ContentId: serde::Serialize
        + for<'de> serde::Deserialize<'de>
        + PartialEq
        + std::fmt::Debug
        + Send
        + Sync,
    T: serde::Serialize + for<'de> serde::Deserialize<'de> + std::fmt::Debug + Send + Sync,
{
    fn begin_batch(&self) -> std::result::Result<LeveldbBatchGuard<'_>, BatchError> {
        self.shared.begin_batch()
    }

    /// Writes the operation and its genesis index entry together.
    fn save_operation(&self, op: &Operation<ContentId, T>) -> Result<()> {
        let key = Self::make_key(&op.id);
        let value = Self::encode_operation(op)?;
        let index_key = Self::genesis_index_key(&op.genesis, &op.id)?;
        self.shared.write_atomically(|batch| {
            batch.put(&key, &value);
            batch.put(&index_key, &[]);
        })?;
        Ok(())
    }

    fn load_operations(&self, genesis: &ContentId) -> Result<Vec<Operation<ContentId, T>>> {
        self.indexed_operation_ids(genesis)?
            .iter()
            .map(|id| {
                self.get_operation(id)?.ok_or_else(|| {
                    CrdtError::Internal(format!("Indexed operation {id} has no stored record"))
                })
            })
            .collect()
    }

    fn get_operation(&self, op_id: &Ulid) -> Result<Option<Operation<ContentId, T>>> {
        let key = Self::make_key(op_id);
        match self.shared.db().get(&key) {
            Some(raw) => Self::decode_operation(&raw).map(Some),
            None => Ok(None),
        }
    }

    fn delete_operation(&self, op_id: &Ulid) -> Result<()> {
        let key = Self::make_key(op_id);
        let index_key = self
            .get_operation(op_id)?
            .map(|op| Self::genesis_index_key(&op.genesis, op_id))
            .transpose()?;
        self.shared.write_atomically(|batch| {
            batch.delete(&key);
            if let Some(index_key) = &index_key {
                batch.delete(index_key);
            }
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::operation::OperationType;
    use crate::storage::SharedLeveldb;
    use serde::{Deserialize, Serialize};
    use tempfile::tempdir;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct DummyContentId(u64);

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct DummyPayload(String);

    fn make_op(id: u64, payload: &str) -> Operation<DummyContentId, DummyPayload> {
        Operation::new(
            DummyContentId(id),
            OperationType::Update(DummyPayload(payload.to_string())),
            "tester".into(),
        )
    }

    fn setup_storage() -> (
        LeveldbStorage<DummyContentId, DummyPayload>,
        tempfile::TempDir,
    ) {
        let dir = tempdir().unwrap();
        let shared = SharedLeveldb::open(dir.path()).unwrap();
        (LeveldbStorage::new(shared), dir)
    }

    #[test]
    fn save_and_load_roundtrip() {
        let (storage, _dir) = setup_storage();
        let op = make_op(1, "hello");
        storage.save_operation(&op).unwrap();

        let retrieved = storage
            .get_operation(&op.id)
            .unwrap()
            .expect("operation should exist");
        assert_eq!(retrieved, op);

        let all = storage.load_operations(&DummyContentId(1)).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0], op);
    }

    #[test]
    fn delete_operation_removes_entry() {
        let (storage, _dir) = setup_storage();
        let op = make_op(7, "bye");
        storage.save_operation(&op).unwrap();

        storage.delete_operation(&op.id).unwrap();
        assert!(storage.get_operation(&op.id).unwrap().is_none());
    }

    #[test]
    fn batch_commit_persists_operations() {
        let (storage, _dir) = setup_storage();

        let guard = storage.begin_batch().unwrap();
        let op_a = make_op(10, "a");
        let op_b = make_op(10, "b");

        storage.save_operation(&op_a).unwrap();
        storage.save_operation(&op_b).unwrap();

        // Operations are not visible before commit.
        assert!(storage.get_operation(&op_a.id).unwrap().is_none());

        guard.commit().unwrap();

        assert!(storage.get_operation(&op_a.id).unwrap().is_some());
        assert!(storage.get_operation(&op_b.id).unwrap().is_some());

        let all = storage.load_operations(&DummyContentId(10)).unwrap();
        assert_eq!(all.len(), 2);
        assert!(all.contains(&op_a));
        assert!(all.contains(&op_b));
    }

    #[test]
    fn load_operations_returns_only_its_genesis_in_id_order() {
        let (storage, _dir) = setup_storage();
        // 1, 2 and 300 have bincode encodings of different widths.
        let mut target = Vec::new();
        for i in 0..3 {
            let op = make_op(1, &format!("target-{i}"));
            storage.save_operation(&op).unwrap();
            target.push(op);
            storage.save_operation(&make_op(2, "other")).unwrap();
            storage.save_operation(&make_op(300, "wide")).unwrap();
        }
        target.sort_by_key(|op| op.id);

        assert_eq!(storage.load_operations(&DummyContentId(1)).unwrap(), target);
        assert_eq!(
            storage.load_operations(&DummyContentId(300)).unwrap().len(),
            3
        );
        assert!(storage
            .load_operations(&DummyContentId(3))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn delete_operation_removes_index_entry() {
        let (storage, _dir) = setup_storage();
        let kept = make_op(7, "kept");
        let deleted = make_op(7, "deleted");
        storage.save_operation(&kept).unwrap();
        storage.save_operation(&deleted).unwrap();

        storage.delete_operation(&deleted.id).unwrap();

        assert_eq!(
            storage.load_operations(&DummyContentId(7)).unwrap(),
            vec![kept]
        );
    }

    #[test]
    fn aborted_batch_persists_neither_operation_nor_index() {
        let (storage, _dir) = setup_storage();
        let op = make_op(11, "aborted");

        {
            let _guard = storage.begin_batch().unwrap();
            storage.save_operation(&op).unwrap();
        }

        assert!(storage.get_operation(&op.id).unwrap().is_none());
        assert!(storage
            .load_operations(&DummyContentId(11))
            .unwrap()
            .is_empty());
    }
}
