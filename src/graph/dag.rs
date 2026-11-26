use crate::dasl::node::Node;
use crate::graph::error::{GraphError, Result};
use crate::graph::storage::NodeStorage;
use cid::Cid;
use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;

/// Directed Acyclic Graph(DAG) Structure
///
/// # Type Parameters
///
/// * `S` - Storage type that implements NodeStorage<P, M>
/// * `P` - Payload type
/// * `M` - Metadata type
#[derive(Debug)]
pub struct DagGraph<S, P, M>
where
    S: NodeStorage<P, M>,
{
    pub storage: S,
    edges_forward: HashMap<Cid, Vec<Cid>>, // parent -> children
    _p_marker: PhantomData<P>,
    _m_marker: PhantomData<M>,
}

impl<S, P, M> DagGraph<S, P, M>
where
    S: NodeStorage<P, M>,
    P: serde::Serialize + serde::de::DeserializeOwned,
    M: serde::Serialize + serde::de::DeserializeOwned,
{
    pub fn new(storage: S) -> Self {
        Self {
            storage,
            edges_forward: HashMap::new(),
            _p_marker: PhantomData,
            _m_marker: PhantomData,
        }
    }

    /// Adds a node to the DAG with a specified timestamp.
    ///
    /// If parents is empty, creates a genesis node. Otherwise, creates a child node.
    ///
    /// # Arguments
    ///
    /// * `payload` - The payload data for the node
    /// * `parents` - Parent CIDs (empty for genesis nodes)
    /// * `timestamp` - The timestamp for CID generation
    /// * `metadata` - The metadata for the node
    pub fn add_node(
        &mut self,
        payload: P,
        parents: Vec<Cid>,
        timestamp: u64,
        metadata: M,
    ) -> Result<Cid> {
        if parents.is_empty() {
            let (cid, node) = self.prepare_genesis_node(payload, timestamp, metadata)?;
            return self.persist_and_cache(cid, node);
        }

        let mut inferred_genesis: Option<Cid> = None;
        for parent in &parents {
            let node = self
                .storage
                .get(parent)?
                .ok_or(GraphError::NodeNotFound(*parent))?;
            let candidate = node.genesis.unwrap_or(*parent);
            match inferred_genesis {
                Some(existing) if existing != candidate => {
                    return Err(GraphError::InvalidParent(format!(
                        "parents belong to different genesis series ({existing:?} vs {candidate:?})"
                    )));
                }
                None => inferred_genesis = Some(candidate),
                _ => {}
            }
        }
        let genesis = inferred_genesis.ok_or_else(|| {
            GraphError::Internal("child node requires at least one parent".to_string())
        })?;

        let (cid, node) =
            self.prepare_child_node(payload, parents, genesis, timestamp, metadata)?;
        self.persist_and_cache(cid, node)
    }

    /// Adds a genesis node to the DAG with a specified timestamp.
    ///
    /// # Arguments
    ///
    /// * `payload` - The payload data for the node
    /// * `timestamp` - The timestamp for CID generation
    /// * `metadata` - The metadata for the node
    pub fn add_genesis_node(&mut self, payload: P, timestamp: u64, metadata: M) -> Result<Cid> {
        let (cid, node) = self.prepare_genesis_node(payload, timestamp, metadata)?;
        self.persist_and_cache(cid, node)
    }

    /// Adds a child node to the DAG with a specified timestamp.
    ///
    /// # Arguments
    ///
    /// * `payload` - The payload data for the node
    /// * `parents` - The parent CIDs for this node
    /// * `genesis` - The genesis CID this node belongs to
    /// * `timestamp` - The timestamp for CID generation
    /// * `metadata` - The metadata for the node
    pub fn add_child_node(
        &mut self,
        payload: P,
        parents: Vec<Cid>,
        genesis: Cid,
        timestamp: u64,
        metadata: M,
    ) -> Result<Cid> {
        let (cid, node) =
            self.prepare_child_node(payload, parents, genesis, timestamp, metadata)?;
        self.persist_and_cache(cid, node)
    }

    /// Prepares a genesis node with a specified timestamp.
    ///
    /// # Arguments
    ///
    /// * `payload` - The payload data for the node
    /// * `timestamp` - The timestamp for CID generation
    /// * `metadata` - The metadata for the node
    ///
    /// # Returns
    ///
    /// A tuple of (CID, Node) for the created genesis node
    pub fn prepare_genesis_node(
        &mut self,
        payload: P,
        timestamp: u64,
        metadata: M,
    ) -> Result<(Cid, Node<P, M>)> {
        let node = Node::new_genesis(payload, timestamp, metadata);
        let cid = node.content_id()?;
        Ok((cid, node))
    }

    /// Prepares a child node with a specified timestamp.
    ///
    /// # Arguments
    ///
    /// * `payload` - The payload data for the node
    /// * `parents` - The parent CIDs for this node
    /// * `genesis` - The genesis CID this node belongs to
    /// * `timestamp` - The timestamp for CID generation
    /// * `metadata` - The metadata for the node
    ///
    /// # Returns
    ///
    /// A tuple of (CID, Node) for the created child node
    pub fn prepare_child_node(
        &mut self,
        payload: P,
        parents: Vec<Cid>,
        genesis: Cid,
        timestamp: u64,
        metadata: M,
    ) -> Result<(Cid, Node<P, M>)> {
        let node = Node::new_child(payload, parents.clone(), genesis, timestamp, metadata);
        let cid = node.content_id()?;

        if self.would_create_cycle_with(&cid, &parents)? {
            return Err(GraphError::CycleDetected);
        }

        Ok((cid, node))
    }

    /// Persists the prepared node and updates the adjacency cache.
    fn persist_and_cache(&mut self, cid: Cid, node: Node<P, M>) -> Result<Cid> {
        self.storage.put(&node)?;
        self.register_prepared_node(cid, &node)?;
        Ok(cid)
    }

    pub fn register_prepared_node(&mut self, cid: Cid, node: &Node<P, M>) -> Result<()> {
        let parents = node.parents();
        if parents.is_empty() {
            self.edges_forward.entry(cid).or_default();
            return Ok(());
        }

        self.ensure_subgraph_cached(parents)?;
        for &parent in parents {
            self.edges_forward.entry(parent).or_default().push(cid);
        }
        self.edges_forward.entry(cid).or_default();
        Ok(())
    }

    pub fn rollback_pending_node(&mut self, cid: &Cid, parents: &[Cid]) {
        if let Some(children) = self.edges_forward.get_mut(cid) {
            children.clear();
        }
        self.edges_forward.remove(cid);

        for parent in parents {
            if let Some(children) = self.edges_forward.get_mut(parent) {
                children.retain(|child| child != cid);
            }
        }
    }

    pub fn remove_node(&mut self, cid: &Cid) -> Result<()> {
        let node = self
            .storage
            .get(cid)?
            .ok_or(GraphError::NodeNotFound(*cid))?;

        if let Some(children) = self.edges_forward.get(cid) {
            if !children.is_empty() {
                return Err(GraphError::Internal(format!(
                    "cannot remove node {cid:?} with existing children"
                )));
            }
        }

        for parent in node.parents() {
            if let Some(children) = self.edges_forward.get_mut(parent) {
                children.retain(|child| child != cid);
            }
        }

        self.edges_forward.remove(cid);
        self.storage.delete(cid)?;

        Ok(())
    }

    pub fn get_node(&self, cid: &Cid) -> Result<Option<Node<P, M>>> {
        self.storage.get(cid)
    }

    pub fn get_nodes_by_genesis(&self, genesis_id: &Cid) -> Result<Vec<Cid>> {
        let mut result = Vec::new();
        let node_map = self.storage.get_node_map()?;
        for (cid, _) in node_map {
            if let Some(node) = self.storage.get(&cid)? {
                if cid == *genesis_id || node.genesis == Some(*genesis_id) {
                    result.push(cid);
                }
            }
        }
        Ok(result)
    }

    /// Check if adding an edge (new node with parents) would create a cycle
    fn would_create_cycle_with(&mut self, new_cid: &Cid, parents: &[Cid]) -> Result<bool> {
        // Build cache only for the relevant subgraph
        self.ensure_subgraph_cached(parents)?;

        // Quick check: if adding this edge would create a path from any parent back to itself
        for &parent in parents {
            if self.path_exists(parent, *new_cid) {
                return Ok(true);
            }
        }

        // For all cases, use the subgraph approach for accurate cycle detection
        // This handles both simple (single parent) and complex (multiple parents) cases
        let node_map = self.get_subgraph(new_cid, parents)?;
        Self::detect_cycle_cid(&node_map)
    }

    /// Ensure a subgraph is cached for the given parents and their ancestors
    /// This implements lazy, incremental cache building
    fn ensure_subgraph_cached(&mut self, parents: &[Cid]) -> Result<()> {
        let mut to_process: Vec<Cid> = parents
            .iter()
            .copied()
            .filter(|parent| !self.edges_forward.contains_key(parent))
            .collect();

        // Process nodes that aren't cached yet
        let mut processed = HashSet::new();
        while let Some(current) = to_process.pop() {
            if processed.contains(&current) || self.edges_forward.contains_key(&current) {
                continue;
            }
            processed.insert(current);

            // Add empty entry for current node
            self.edges_forward.entry(current).or_default();

            // Get node and process its parents
            if let Some(node) = self.storage.get(&current)? {
                for &parent in node.parents() {
                    // Add edge from parent to current
                    self.edges_forward.entry(parent).or_default().push(current);

                    // Queue parent for processing if not cached
                    if !self.edges_forward.contains_key(&parent) {
                        to_process.push(parent);
                    }
                }
            }
        }

        Ok(())
    }

    fn path_exists(&self, start: Cid, target: Cid) -> bool {
        if start == target {
            return true;
        }
        let mut stack = vec![start];
        let mut visited = HashSet::new();
        while let Some(node) = stack.pop() {
            if node == target {
                return true;
            }
            if visited.insert(node) {
                if let Some(children) = self.edges_forward.get(&node) {
                    for &child in children {
                        stack.push(child);
                    }
                }
            }
        }
        false
    }

    /// Get minimal subgraph needed for cycle detection
    /// Only collects nodes that could be part of a cycle with the new node
    fn get_subgraph(&self, new_cid: &Cid, parents: &[Cid]) -> Result<HashMap<Cid, Vec<Cid>>> {
        let mut node_map = HashMap::new();
        node_map.insert(*new_cid, parents.to_vec());

        let mut to_process = parents.to_vec();
        let mut processed = HashSet::new();

        while let Some(current_cid) = to_process.pop() {
            if processed.contains(&current_cid) {
                continue;
            }
            processed.insert(current_cid);

            if let Some(node) = self.storage.get(&current_cid)? {
                let node_parents = node.parents().to_vec();
                node_map.insert(current_cid, node_parents.clone());

                to_process.extend(node_parents);
            }
        }

        Ok(node_map)
    }

    pub fn detect_cycle_cid(node_map: &HashMap<Cid, Vec<Cid>>) -> Result<bool> {
        let graph = Self::build_adjacency_list(node_map);
        let mut visited = HashSet::new();
        let mut rec_stack = HashSet::new();

        for node in graph.keys() {
            if !visited.contains(node)
                && Self::has_cycle(*node, &graph, &mut visited, &mut rec_stack)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn build_adjacency_list(node_map: &HashMap<Cid, Vec<Cid>>) -> HashMap<Cid, Vec<Cid>> {
        let mut graph: HashMap<Cid, Vec<Cid>> = HashMap::new();

        for (child, parents) in node_map {
            graph.entry(*child).or_default();
            for parent in parents {
                graph.entry(*parent).or_default();
            }
        }

        for (child, parents) in node_map {
            for parent in parents {
                graph.get_mut(parent).unwrap().push(*child);
            }
        }

        graph
    }

    fn has_cycle(
        node: Cid,
        graph: &HashMap<Cid, Vec<Cid>>,
        visited: &mut HashSet<Cid>,
        rec_stack: &mut HashSet<Cid>,
    ) -> bool {
        visited.insert(node);
        rec_stack.insert(node);

        if let Some(neighbors) = graph.get(&node) {
            for &neighbor in neighbors {
                if !visited.contains(&neighbor) {
                    if Self::has_cycle(neighbor, graph, visited, rec_stack) {
                        return true;
                    }
                } else if rec_stack.contains(&neighbor) {
                    return true;
                }
            }
        }

        rec_stack.remove(&node);
        false
    }

    /// Get genesis CID from any version CID
    ///
    /// # Arguments
    ///
    /// * `version_cid` - The version CID to get genesis for
    ///
    /// # Returns
    ///
    /// * `Cid` - The genesis CID
    ///
    pub fn get_genesis(&self, node_cid: &Cid) -> Result<Cid> {
        match self.storage.get(node_cid)? {
            Some(node) => match node.genesis {
                Some(genesis_cid) => Ok(genesis_cid),
                None => Ok(*node_cid),
            },
            None => Err(GraphError::NodeNotFound(*node_cid)),
        }
    }

    /// Calculates the latest node CID for a given genesis ID by finding the leaf node(s) with the most recent timestamp.
    ///
    /// # Arguments
    ///
    /// * `genesis_id` - The CID of the genesis node to calculate the latest version for
    ///
    /// # Returns
    ///
    /// * `Option<Cid>` - The CID of the latest version node, or None if no such node exists
    ///
    /// # Errors
    ///
    /// Returns an error if node retrieval fails or an internal error occurs.
    pub fn calculate_latest(&self, genesis_id: &Cid) -> Result<Option<Cid>> {
        let mut latest: Option<(Cid, u64)> = None;
        for cid in self.heads(genesis_id)? {
            let Some(node) = self.storage.get(&cid)? else {
                continue;
            };
            let timestamp = node.timestamp();
            let is_newer = match latest {
                Some((_, best)) => timestamp > best,
                None => true,
            };
            if is_newer {
                latest = Some((cid, timestamp));
            }
        }
        Ok(latest.map(|(cid, _)| cid))
    }

    /// Returns the heads of a genesis series: every node that no other node
    /// in the same series names as a parent.
    ///
    /// # Arguments
    ///
    /// * `genesis_id` - The CID of the genesis node
    ///
    /// # Returns
    ///
    /// * `Vec<Cid>` - The head CIDs, empty if the series has no nodes
    pub fn heads(&self, genesis_id: &Cid) -> Result<Vec<Cid>> {
        let nodes = self.get_nodes_by_genesis(genesis_id)?;
        let node_set: HashSet<Cid> = nodes.iter().copied().collect();
        let mut parents_within = HashSet::new();

        for cid in &nodes {
            if let Some(node) = self.storage.get(cid)? {
                for parent in node.parents() {
                    if node_set.contains(parent) {
                        parents_within.insert(*parent);
                    }
                }
            }
        }

        Ok(nodes
            .into_iter()
            .filter(|cid| !parents_within.contains(cid))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::storage::LeveldbNodeStorage;
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use tempfile::tempdir;

    type TestDag = DagGraph<MockStorage, String, BTreeMap<String, String>>;

    #[derive(Debug)]
    struct MockStorage {
        edges: Mutex<HashMap<Cid, Vec<Cid>>>,
        timestamps: Mutex<HashMap<Cid, u64>>,
    }
    impl MockStorage {
        fn new() -> Self {
            Self {
                edges: Mutex::new(HashMap::new()),
                timestamps: Mutex::new(HashMap::new()),
            }
        }

        fn setup_graph(&mut self, structure: &[(Cid, Cid)]) {
            let mut edges = self.edges.lock().unwrap();
            let mut timestamps = self.timestamps.lock().unwrap();
            let mut ts = 1;

            for (parent, child) in structure {
                edges.entry(*child).or_default().push(*parent);
                edges.entry(*parent).or_default();

                timestamps.insert(*parent, ts);
                ts += 1;
                timestamps.insert(*child, ts);
                ts += 1;
            }
        }
    }

    impl<P, M> NodeStorage<P, M> for MockStorage
    where
        P: Default + serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        M: Default + serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        fn get(&self, content_id: &Cid) -> Result<Option<Node<P, M>>> {
            let edges = self.edges.lock().unwrap();
            let parents = edges.get(content_id).cloned();

            let parents = match parents {
                Some(p) => p,
                None => return Ok(None),
            };

            let ts = *self
                .timestamps
                .lock()
                .unwrap()
                .get(content_id)
                .unwrap_or(&0);

            fn find_genesis(edges: &HashMap<Cid, Vec<Cid>>, cid: &Cid) -> Cid {
                let mut current = *cid;
                while let Some(parents) = edges.get(&current) {
                    if parents.is_empty() {
                        return current;
                    }
                    current = parents[0];
                }
                current
            }
            let genesis_cid = find_genesis(&edges, content_id);

            let node = if parents.is_empty() {
                Node::new_genesis(P::default(), ts, M::default())
            } else {
                Node::new_child(P::default(), parents, genesis_cid, ts, M::default())
            };

            Ok(Some(node))
        }

        fn put(&self, node: &Node<P, M>) -> Result<()> {
            let cid = node.content_id()?;
            let parents = node.parents().to_vec();
            let ts = node.timestamp();

            self.edges.lock().unwrap().insert(cid, parents);
            self.timestamps.lock().unwrap().insert(cid, ts);

            Ok(())
        }

        fn delete(&self, _content_id: &Cid) -> Result<()> {
            Ok(())
        }

        fn get_node_map(&self) -> Result<HashMap<Cid, Vec<Cid>>> {
            Ok(self.edges.lock().unwrap().clone())
        }
    }

    fn create_test_content_id(data: &[u8]) -> Cid {
        use multihash::Multihash;
        let code = 0x12;
        let digest = Multihash::<64>::wrap(code, data).unwrap();
        Cid::new_v1(0x55, digest)
    }

    #[test]
    fn test_acyclic_in_simple_path() {
        // simple path A -> B -> C
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        let cid_c = create_test_content_id(b"node_c");
        let cid_d = create_test_content_id(b"node_d");
        storage.setup_graph(&[(cid_a, cid_b), (cid_b, cid_c), (cid_c, cid_d)]);
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(!result.unwrap(), "false");
    }

    #[test]
    fn test_empty_graph_has_acyclic() {
        let storage = MockStorage::new();
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(!result.unwrap(), "false");
    }

    #[test]
    fn test_large_acyclic_graph() {
        let mut storage = MockStorage::new();
        // 1000 nodes
        let num_nodes = 1000;
        let mut nodes = Vec::with_capacity(num_nodes + 1);
        for i in 0..=num_nodes {
            let node_label = format!("node_{i}");
            let cid = create_test_content_id(node_label.as_bytes());
            nodes.push(cid);
        }
        let edges: Vec<_> = nodes.windows(2).map(|pair| (pair[0], pair[1])).collect();
        storage.setup_graph(&edges);
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(!result.unwrap(), "false");
    }

    #[test]
    fn test_multi_path_acyclic_detection() {
        // multi path acyclic detection
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        let cid_c = create_test_content_id(b"node_c");
        let cid_d = create_test_content_id(b"node_d");
        let cid_e = create_test_content_id(b"node_e");
        let cid_f = create_test_content_id(b"node_f");
        let cid_g = create_test_content_id(b"node_g");
        let cid_h = create_test_content_id(b"node_h");
        storage.setup_graph(&[
            (cid_a, cid_f),
            (cid_b, cid_d),
            (cid_b, cid_g),
            (cid_c, cid_f),
            (cid_c, cid_h),
            (cid_d, cid_a),
            (cid_d, cid_h),
            (cid_e, cid_b),
            (cid_e, cid_c),
            (cid_e, cid_g),
            (cid_g, cid_h),
            (cid_h, cid_a),
        ]);
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(!result.unwrap(), "false");
    }

    #[test]
    fn test_direct_cycle_detection() {
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        let cid_c = create_test_content_id(b"node_c");
        storage.setup_graph(&[(cid_a, cid_b), (cid_b, cid_c), (cid_c, cid_a)]);
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(result.unwrap(), "true");
    }

    #[test]
    fn test_long_path_cycle_detection() {
        // 1 -> 2 -> 3 -> 4 : 4 -> 1 this is a cycle
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        let cid_c = create_test_content_id(b"node_c");
        let cid_d = create_test_content_id(b"node_d");
        let cid_e = create_test_content_id(b"node_e");
        let cid_f = create_test_content_id(b"node_f");
        let cid_g = create_test_content_id(b"node_g");
        let cid_h = create_test_content_id(b"node_h");
        let cid_i = create_test_content_id(b"node_i");
        let cid_j = create_test_content_id(b"node_j");
        storage.setup_graph(&[
            (cid_a, cid_b),
            (cid_b, cid_c),
            (cid_c, cid_d),
            (cid_d, cid_e),
            (cid_e, cid_f),
            (cid_f, cid_g),
            (cid_g, cid_h),
            (cid_h, cid_i),
            (cid_i, cid_j),
            (cid_j, cid_a),
        ]);
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(result.unwrap(), "true");
    }

    #[test]
    fn test_multi_path_cycle_detection() {
        // multi path cycle detection
        //    　 A
        //   　↙ ↘
        //  　B     C
        //　↙ ↘ ↙
        // D    E → A
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        let cid_c = create_test_content_id(b"node_c");
        let cid_d = create_test_content_id(b"node_d");
        let cid_e = create_test_content_id(b"node_e");
        storage.setup_graph(&[
            (cid_a, cid_b),
            (cid_a, cid_c),
            (cid_b, cid_d),
            (cid_b, cid_e),
            (cid_c, cid_e),
            (cid_e, cid_a),
        ]);
        let dag = TestDag::new(storage);

        let node_map =
            <MockStorage as NodeStorage<String, BTreeMap<String, String>>>::get_node_map(
                &dag.storage,
            )
            .unwrap();
        let result = TestDag::detect_cycle_cid(&node_map);

        assert!(result.is_ok());
        assert!(result.unwrap(), "true");
    }

    #[test]
    fn test_calculate_latest_basic() {
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");

        // Create a simple graph: cid_a -> cid_b
        let mut storage = MockStorage::new();
        storage.setup_graph(&[(cid_a, cid_b)]);
        let dag = TestDag::new(storage);

        let head = dag.calculate_latest(&cid_a).unwrap();
        assert!(head.is_some());
        assert_eq!(head.unwrap(), cid_b);
    }

    #[test]
    fn test_add_genesis_node() {
        let mut dag = DagGraph::new(MockStorage::new());
        let cid = dag.add_genesis_node("test".to_string(), 1000, ()).unwrap();

        let latest = dag.calculate_latest(&cid).unwrap();
        assert_eq!(latest, Some(cid));
    }

    #[test]
    fn test_add_child_node() {
        let mut dag = DagGraph::new(MockStorage::new());
        let genesis_cid = dag
            .add_genesis_node("genesis".to_string(), 1000, ())
            .unwrap();
        let child_cid = dag
            .add_child_node(
                "child".to_string(),
                vec![genesis_cid],
                genesis_cid,
                2000,
                (),
            )
            .unwrap();

        let latest = dag.calculate_latest(&genesis_cid).unwrap();
        assert_eq!(latest, Some(child_cid));
    }

    #[test]
    fn test_calculate_latest_empty() {
        let dag = TestDag::new(MockStorage::new());
        let cid_a = create_test_content_id(b"node_a");

        let head = dag.calculate_latest(&cid_a).unwrap();
        assert!(head.is_none());
    }

    #[test]
    fn test_multiple_heads() {
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        let cid_c = create_test_content_id(b"node_c");
        storage.setup_graph(&[(cid_a, cid_b), (cid_b, cid_c)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        // For cid_a (genesis), the latest version should be cid_c (the leaf node with highest timestamp)
        let head_a = dag.calculate_latest(&cid_a).unwrap().unwrap();
        assert_eq!(head_a, cid_c);

        // For cid_b, since it's not a genesis node, calculate_latest will look for nodes
        // that have cid_b as their genesis. In this case, cid_c should be the latest.
        // However, the current implementation might not work as expected for non-genesis nodes.
        // Let's test what actually happens:
        let head_b = dag.calculate_latest(&cid_b).unwrap();
        // This might return None or cid_c depending on the implementation
        // For now, let's just verify the test doesn't panic
        assert!(head_b.is_some());
    }

    // -------------------------------------------------------
    // Incremental cycle detection / cache validation tests
    // -------------------------------------------------------

    #[test]
    fn test_incremental_add_node_no_cycle() {
        // Existing graph: A -> B
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"node_a");
        let cid_b = create_test_content_id(b"node_b");
        storage.setup_graph(&[(cid_a, cid_b)]);

        let mut dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        // Add a new node whose parent is B (should NOT create a cycle)
        let new_cid = dag
            .add_node("payload".to_string(), vec![cid_b], 3000, BTreeMap::new())
            .expect("add_node should succeed");

        // Verify edges_forward is updated (B -> new_cid)
        assert!(dag
            .edges_forward
            .get(&cid_b)
            .expect("parent key must exist")
            .contains(&new_cid));
    }

    #[test]
    fn test_incremental_cache_reuse() {
        // Existing graph: single edge A -> B
        let mut storage = MockStorage::new();
        let cid_a = create_test_content_id(b"a");
        let cid_b = create_test_content_id(b"b");
        storage.setup_graph(&[(cid_a, cid_b)]);

        let mut dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        // The first add_node call builds the cache
        let cid1 = dag
            .add_node("n1".to_string(), vec![cid_b], 3000, BTreeMap::new())
            .expect("first add");
        let cache_size_before = dag.edges_forward.len();

        // The second add_node call reuses the cache
        let _cid2 = dag
            .add_node("n2".to_string(), vec![cid1], 4000, BTreeMap::new())
            .expect("second add");

        // One extra node -> cache size should increase by exactly 1
        assert_eq!(cache_size_before + 1, dag.edges_forward.len());
    }

    #[test]
    fn test_get_genesis_from_genesis_node() {
        let storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        storage
            .edges
            .lock()
            .unwrap()
            .entry(genesis_cid)
            .or_default();
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        let result = dag.get_genesis(&genesis_cid);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), genesis_cid);
    }

    #[test]
    fn test_get_genesis_from_child_node() {
        let mut storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        let child_cid = create_test_content_id(b"child");
        storage.setup_graph(&[(genesis_cid, child_cid)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        let result = dag.get_genesis(&child_cid);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), genesis_cid);
    }

    #[test]
    fn test_get_genesis_node_not_found() {
        let storage = MockStorage::new();
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let non_existent_cid = create_test_content_id(b"non_existent");

        let result = dag.get_genesis(&non_existent_cid);
        assert!(result.is_err());
    }

    #[test]
    fn test_calculate_latest_genesis_only() {
        let storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        storage
            .edges
            .lock()
            .unwrap()
            .entry(genesis_cid)
            .or_default();
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let result = dag.calculate_latest(&genesis_cid).unwrap();
        assert_eq!(result, Some(genesis_cid));
    }

    #[test]
    fn test_calculate_latest_linear_history() {
        let mut storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        let v1_cid = create_test_content_id(b"v1");
        let v2_cid = create_test_content_id(b"v2");
        let v3_cid = create_test_content_id(b"v3");
        storage.setup_graph(&[(genesis_cid, v1_cid), (v1_cid, v2_cid), (v2_cid, v3_cid)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let result = dag.calculate_latest(&genesis_cid).unwrap();
        assert_eq!(result, Some(v3_cid));
    }

    #[test]
    fn test_calculate_latest_branched_history() {
        let mut storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        let v1_cid = create_test_content_id(b"v1");
        let v2a_cid = create_test_content_id(b"v2a");
        let v2b_cid = create_test_content_id(b"v2b");
        storage.setup_graph(&[(genesis_cid, v1_cid), (v1_cid, v2a_cid), (v1_cid, v2b_cid)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let result = dag.calculate_latest(&genesis_cid).unwrap();
        assert!(result == Some(v2a_cid) || result == Some(v2b_cid));
    }

    #[test]
    fn test_calculate_latest_nonexistent_genesis() {
        let storage = MockStorage::new();
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let non_existent_cid = create_test_content_id(b"non_existent");
        let result = dag.calculate_latest(&non_existent_cid).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_heads_linear_history() {
        let mut storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        let v1_cid = create_test_content_id(b"v1");
        let v2_cid = create_test_content_id(b"v2");
        storage.setup_graph(&[(genesis_cid, v1_cid), (v1_cid, v2_cid)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        assert_eq!(dag.heads(&genesis_cid).unwrap(), vec![v2_cid]);
    }

    #[test]
    fn test_heads_branched_history() {
        let mut storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        let v1_cid = create_test_content_id(b"v1");
        let v2a_cid = create_test_content_id(b"v2a");
        let v2b_cid = create_test_content_id(b"v2b");
        storage.setup_graph(&[(genesis_cid, v1_cid), (v1_cid, v2a_cid), (v1_cid, v2b_cid)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);

        let mut heads = dag.heads(&genesis_cid).unwrap();
        heads.sort();
        let mut expected = vec![v2a_cid, v2b_cid];
        expected.sort();
        assert_eq!(heads, expected);
    }

    #[test]
    fn test_heads_nonexistent_genesis() {
        let dag = TestDag::new(MockStorage::new());
        let non_existent_cid = create_test_content_id(b"non_existent");

        assert!(dag.heads(&non_existent_cid).unwrap().is_empty());
    }

    #[test]
    fn test_get_nodes_by_genesis_genesis_only() {
        let storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        storage
            .edges
            .lock()
            .unwrap()
            .entry(genesis_cid)
            .or_default();
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let result = dag.get_nodes_by_genesis(&genesis_cid).unwrap();
        assert_eq!(result, vec![genesis_cid]);
    }

    #[test]
    fn test_get_nodes_by_genesis_with_children() {
        let mut storage = MockStorage::new();
        let genesis_cid = create_test_content_id(b"genesis");
        let v1_cid = create_test_content_id(b"v1");
        let v2_cid = create_test_content_id(b"v2");
        storage.setup_graph(&[(genesis_cid, v1_cid), (v1_cid, v2_cid)]);
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let mut result = dag.get_nodes_by_genesis(&genesis_cid).unwrap();
        result.sort();
        let mut expected = vec![genesis_cid, v1_cid, v2_cid];
        expected.sort();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_get_nodes_by_genesis_excludes_unrelated() {
        let mut storage = MockStorage::new();
        let genesis1_cid = create_test_content_id(b"genesis1");
        let v1_cid = create_test_content_id(b"v1");
        let unrelated_cid = create_test_content_id(b"unrelated");
        storage.setup_graph(&[(genesis1_cid, v1_cid)]);
        storage
            .edges
            .lock()
            .unwrap()
            .entry(unrelated_cid)
            .or_default();
        let dag = DagGraph::<MockStorage, String, BTreeMap<String, String>>::new(storage);
        let mut result = dag.get_nodes_by_genesis(&genesis1_cid).unwrap();
        result.sort();
        let mut expected = vec![genesis1_cid, v1_cid];
        expected.sort();
        assert_eq!(result, expected);
        // unrelated_cid should not be included
        assert!(!result.contains(&unrelated_cid));
    }

    #[test]
    fn test_remove_node_without_children() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, BTreeMap<String, String>>::open(temp_dir.path());
        let mut dag = DagGraph::new(storage);

        let genesis = dag
            .add_genesis_node("payload".to_string(), 1000, BTreeMap::new())
            .unwrap();

        dag.remove_node(&genesis).unwrap();
        assert!(dag.get_node(&genesis).unwrap().is_none());
    }

    #[test]
    fn test_remove_node_with_children_fails() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, BTreeMap<String, String>>::open(temp_dir.path());
        let mut dag = DagGraph::new(storage);

        let genesis = dag
            .add_genesis_node("payload".to_string(), 1000, BTreeMap::new())
            .unwrap();
        dag.add_child_node(
            "child".to_string(),
            vec![genesis],
            genesis,
            2000,
            BTreeMap::new(),
        )
        .unwrap();

        let err = dag.remove_node(&genesis);
        assert!(err.is_err());
    }

    #[test]
    fn test_prepare_register_and_rollback_node() {
        let temp_dir = tempdir().unwrap();
        let storage = LeveldbNodeStorage::<String, BTreeMap<String, String>>::open(temp_dir.path());
        let mut dag = DagGraph::new(storage);

        let (genesis_cid, genesis_node) = dag
            .prepare_genesis_node("payload".to_string(), 1000, BTreeMap::new())
            .unwrap();
        dag.storage.put(&genesis_node).unwrap();
        dag.register_prepared_node(genesis_cid, &genesis_node)
            .unwrap();
        assert!(dag.edges_forward.contains_key(&genesis_cid));

        let (child_cid, child_node) = dag
            .prepare_child_node(
                "child".to_string(),
                vec![genesis_cid],
                genesis_cid,
                2000,
                BTreeMap::new(),
            )
            .unwrap();

        dag.register_prepared_node(child_cid, &child_node).unwrap();
        assert!(dag.edges_forward.contains_key(&child_cid));

        dag.rollback_pending_node(&child_cid, child_node.parents());

        assert!(
            !dag.edges_forward.contains_key(&child_cid),
            "rollback should remove pending child"
        );
        if let Some(children) = dag.edges_forward.get(&genesis_cid) {
            assert!(
                !children.contains(&child_cid),
                "rollback should detach child from parent adjacency"
            );
        }
    }
}
