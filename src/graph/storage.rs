use crate::dasl::node::Node;
use crate::graph::error::{GraphError, Result};
use crate::storage::{SharedLeveldb, SharedLeveldbAccess};
use cid::Cid;
use rusty_leveldb::{LdbIterator, WriteBatch};
use std::path::Path;
use std::sync::Arc;

/// LevelDB namespace for node bodies: `0x10 | node_cid`.
pub(crate) const NODE_KEY_PREFIX: u8 = 0x10;
/// LevelDB namespace for the per-genesis index: `0x11 | genesis_cid | node_cid`.
/// CID bytes are self-delimiting, so one genesis never matches as a prefix of another.
pub(crate) const GENESIS_INDEX_PREFIX: u8 = 0x11;

/// The ancestry facts of a node: enough to find heads and the latest
/// version without decoding the payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSummary {
    pub cid: Cid,
    pub parents: Vec<Cid>,
    pub timestamp: u64,
}

/// Minimal interface required for persisting DAG nodes.
pub trait NodeStorage<P, M>: Send + Sync {
    fn get(&self, content_id: &Cid) -> Result<Option<Node<P, M>>>;
    fn put(&self, node: &Node<P, M>) -> Result<()>;
    fn delete(&self, content_id: &Cid) -> Result<()>;
    /// Summaries of every node in the series of `genesis`, the genesis node included.
    fn summaries_by_genesis(&self, genesis: &Cid) -> Result<Vec<NodeSummary>>;
}

/// [`NodeStorage`] implementation backed by a shared LevelDB instance.
pub struct LeveldbNodeStorage<P, M> {
    shared: Arc<SharedLeveldb>,
    _marker: std::marker::PhantomData<(P, M)>,
}

impl<P, M> Clone for LeveldbNodeStorage<P, M> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<P, M> LeveldbNodeStorage<P, M> {
    /// Opens LevelDB and wraps it in a shared handle.
    pub fn open<Pth: AsRef<Path>>(path: Pth) -> Self {
        let shared = SharedLeveldb::open(path).expect("Failed to open LevelDB");
        Self::new(shared)
    }

    /// Creates the storage from an existing [`SharedLeveldb`] handle.
    pub fn new(shared: Arc<SharedLeveldb>) -> Self {
        Self {
            shared,
            _marker: std::marker::PhantomData,
        }
    }

    /// Builds the LevelDB key for a node body.
    fn make_key(cid: &Cid) -> Vec<u8> {
        let mut v = vec![NODE_KEY_PREFIX];
        v.extend_from_slice(&cid.to_bytes());
        v
    }

    fn genesis_index_prefix(genesis: &Cid) -> Vec<u8> {
        let mut v = vec![GENESIS_INDEX_PREFIX];
        v.extend_from_slice(&genesis.to_bytes());
        v
    }

    /// A genesis node has no `genesis` field and is indexed under its own CID.
    fn genesis_index_key(node_cid: &Cid, node_genesis: Option<Cid>) -> Vec<u8> {
        let mut v = Self::genesis_index_prefix(&node_genesis.unwrap_or(*node_cid));
        v.extend_from_slice(&node_cid.to_bytes());
        v
    }

    fn encode_summary_value(parents: &[Cid], timestamp: u64) -> Result<Vec<u8>> {
        serde_cbor::to_vec(&(parents, timestamp))
            .map_err(|e| GraphError::NodeOperation(e.to_string()))
    }

    fn decode_summary_value(raw: &[u8]) -> Result<(Vec<Cid>, u64)> {
        serde_cbor::from_slice(raw).map_err(|e| GraphError::NodeOperation(e.to_string()))
    }

    /// Applies the edits together: into the active batch if there is one,
    /// otherwise as a single atomic LevelDB write.
    fn write_atomically<F>(&self, edits: F) -> Result<()>
    where
        F: Fn(&mut WriteBatch),
    {
        if self.shared.with_active_batch(&edits).is_none() {
            let mut batch = WriteBatch::default();
            edits(&mut batch);
            self.shared
                .db()
                .write(batch, false)
                .map_err(GraphError::Storage)?;
        }
        Ok(())
    }
}

impl<P, M> SharedLeveldbAccess for LeveldbNodeStorage<P, M> {
    fn shared_leveldb(&self) -> Option<Arc<SharedLeveldb>> {
        Some(self.shared.clone())
    }
}

impl<P, M> NodeStorage<P, M> for LeveldbNodeStorage<P, M>
where
    P: serde::Serialize + for<'de> serde::Deserialize<'de> + Clone + Send + Sync,
    M: serde::Serialize + for<'de> serde::Deserialize<'de> + Clone + Send + Sync,
{
    fn get(&self, cid: &Cid) -> Result<Option<Node<P, M>>> {
        let key = Self::make_key(cid);
        match self.shared.db().get(&key) {
            Some(raw) => {
                let node =
                    Node::from_bytes(&raw).map_err(|e| GraphError::NodeOperation(e.to_string()))?;
                Ok(Some(node))
            }
            None => Ok(None),
        }
    }

    /// Writes the body and its genesis index entry together. The index value
    /// is derived here and nowhere else, so it cannot drift from the body.
    fn put(&self, node: &Node<P, M>) -> Result<()> {
        let bytes = node
            .to_bytes()
            .map_err(|e| GraphError::NodeOperation(e.to_string()))?;
        let cid = node
            .content_id()
            .map_err(|e| GraphError::NodeOperation(e.to_string()))?;
        let body_key = Self::make_key(&cid);
        let index_key = Self::genesis_index_key(&cid, node.genesis);
        let index_value = Self::encode_summary_value(node.parents(), node.timestamp())?;
        self.write_atomically(|batch| {
            batch.put(&body_key, &bytes);
            batch.put(&index_key, &index_value);
        })
    }

    fn delete(&self, cid: &Cid) -> Result<()> {
        let body_key = Self::make_key(cid);
        let index_key = self
            .get(cid)?
            .map(|node| Self::genesis_index_key(cid, node.genesis));
        self.write_atomically(|batch| {
            batch.delete(&body_key);
            if let Some(index_key) = &index_key {
                batch.delete(index_key);
            }
        })
    }

    fn summaries_by_genesis(&self, genesis: &Cid) -> Result<Vec<NodeSummary>> {
        let prefix = Self::genesis_index_prefix(genesis);
        let mut iter = self.shared.db().new_iter().map_err(GraphError::Storage)?;
        iter.seek(&prefix);
        let mut summaries = Vec::new();

        while let Some((key, value)) = iter.current() {
            let Some(node_bytes) = key.strip_prefix(prefix.as_slice()) else {
                break;
            };
            let cid =
                Cid::try_from(node_bytes).map_err(|e| GraphError::NodeOperation(e.to_string()))?;
            let (parents, timestamp) = Self::decode_summary_value(&value)?;
            summaries.push(NodeSummary {
                cid,
                parents,
                timestamp,
            });
            iter.advance();
        }
        Ok(summaries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dasl::node::Node;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tempfile::tempdir;

    /// Creates a simple test node helper.
    fn create_test_node(payload: &str) -> Node<String, String> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Node::new_genesis(payload.to_string(), timestamp, "metadata".to_string())
    }

    #[test]
    fn test_put_and_get() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());

        let node = create_test_node("test-payload");
        let cid = node.content_id().unwrap();

        storage.put(&node).unwrap();
        let retrieved_node = storage.get(&cid).unwrap();
        assert!(retrieved_node.is_some());

        let retrieved_node = retrieved_node.unwrap();
        assert_eq!(
            retrieved_node.content_id().unwrap(),
            node.content_id().unwrap()
        );
        assert_eq!(retrieved_node.payload(), node.payload());
        assert_eq!(retrieved_node.metadata(), node.metadata());
    }

    #[test]
    fn test_delete() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());

        let node = create_test_node("delete-test");
        let cid = node.content_id().unwrap();
        storage.put(&node).unwrap();
        assert!(storage.get(&cid).unwrap().is_some());

        storage.delete(&cid).unwrap();

        assert!(storage.get(&cid).unwrap().is_none());
    }

    #[test]
    fn test_multiple_nodes() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());
        let node1 = create_test_node("payload-1");
        let node2 = create_test_node("payload-2");
        let node3 = create_test_node("payload-3");

        storage.put(&node1).unwrap();
        storage.put(&node2).unwrap();
        storage.put(&node3).unwrap();

        assert!(storage.get(&node1.content_id().unwrap()).unwrap().is_some());
        assert!(storage.get(&node2.content_id().unwrap()).unwrap().is_some());
        assert!(storage.get(&node3.content_id().unwrap()).unwrap().is_some());

        assert_eq!(
            storage
                .get(&node1.content_id().unwrap())
                .unwrap()
                .unwrap()
                .payload(),
            "payload-1"
        );
        assert_eq!(
            storage
                .get(&node2.content_id().unwrap())
                .unwrap()
                .unwrap()
                .payload(),
            "payload-2"
        );
        assert_eq!(
            storage
                .get(&node3.content_id().unwrap())
                .unwrap()
                .unwrap()
                .payload(),
            "payload-3"
        );
    }

    #[test]
    fn test_nonexistent_node() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());

        let node = create_test_node("nonexistent");
        let cid = node.content_id().unwrap();

        assert!(storage.get(&cid).unwrap().is_none());
    }

    fn put_child(
        storage: &LeveldbNodeStorage<String, String>,
        parent: Cid,
        genesis: Cid,
        timestamp: u64,
    ) -> Cid {
        let child = Node::new_child(
            "child".to_string(),
            vec![parent],
            genesis,
            timestamp,
            "metadata".to_string(),
        );
        storage.put(&child).unwrap();
        child.content_id().unwrap()
    }

    #[test]
    fn test_summaries_by_genesis_returns_only_its_series() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());
        let genesis_a = Node::new_genesis("a".to_string(), 1, "metadata".to_string());
        let genesis_b = Node::new_genesis("b".to_string(), 2, "metadata".to_string());
        let a = genesis_a.content_id().unwrap();
        let b = genesis_b.content_id().unwrap();
        storage.put(&genesis_a).unwrap();
        storage.put(&genesis_b).unwrap();
        let a_child = put_child(&storage, a, a, 3);
        put_child(&storage, b, b, 4);

        let mut summaries = storage.summaries_by_genesis(&a).unwrap();
        summaries.sort_by_key(|summary| summary.timestamp);

        assert_eq!(
            summaries,
            vec![
                NodeSummary {
                    cid: a,
                    parents: vec![],
                    timestamp: 1,
                },
                NodeSummary {
                    cid: a_child,
                    parents: vec![a],
                    timestamp: 3,
                },
            ]
        );
    }

    #[test]
    fn test_summaries_by_genesis_unknown_genesis_is_empty() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());
        let stored = create_test_node("stored");
        storage.put(&stored).unwrap();

        let unknown = create_test_node("unknown").content_id().unwrap();

        assert!(storage.summaries_by_genesis(&unknown).unwrap().is_empty());
    }

    #[test]
    fn test_delete_removes_genesis_index_entry() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());
        let genesis = create_test_node("genesis");
        let genesis_cid = genesis.content_id().unwrap();
        storage.put(&genesis).unwrap();
        let child = put_child(&storage, genesis_cid, genesis_cid, 2);

        storage.delete(&child).unwrap();

        let cids: Vec<Cid> = storage
            .summaries_by_genesis(&genesis_cid)
            .unwrap()
            .into_iter()
            .map(|summary| summary.cid)
            .collect();
        assert_eq!(cids, vec![genesis_cid]);
    }

    #[test]
    fn test_aborted_batch_persists_neither_body_nor_index() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, String>::open(temp_dir.path());
        let node = create_test_node("aborted");
        let cid = node.content_id().unwrap();

        {
            let _guard = storage.shared.begin_batch().unwrap();
            storage.put(&node).unwrap();
        }

        assert!(storage.get(&cid).unwrap().is_none());
        assert!(storage.summaries_by_genesis(&cid).unwrap().is_empty());
    }
}
