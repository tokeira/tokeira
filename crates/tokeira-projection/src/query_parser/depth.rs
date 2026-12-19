//! Height of the SQL tree before the visibility parser balances Boolean
//! chains or discards expressions. Each successful production leaves one
//! height on the operand stack, including syntax the converter ignores.
//!
//! sqlparser v0.1.0 counts edges from the statement at depth zero and
//! checks only after a successful parse (ast.go:44-67,112-129,199-216,
//! go.mod:52 @ v1.32.0). A syntax error anywhere therefore wins.

const MAX_AST_DEPTH: usize = 1_000;

#[derive(Clone, Copy, Default)]
struct Height {
    edges: usize,
    // CASE bodies are parsed later. Only paths through an outstanding
    // body need to retain their children instead of just their maximum.
    children: Option<usize>,
}

#[derive(Default)]
pub(super) struct Heights {
    operands: Vec<Height>,
    deferred: Vec<[Height; 2]>,
}

impl Heights {
    /// A subtree of known height. A literal has no children.
    pub(super) fn push(&mut self, edges: usize) {
        self.operands.push(Height {
            edges,
            children: None,
        });
    }

    fn pop(&mut self) -> Height {
        self.operands.pop().expect("one height per parsed subtree")
    }

    /// Add the edges through wrappers that sqlparser walks.
    pub(super) fn wrap(&mut self, edges: usize) {
        self.operands.last_mut().expect("parsed operand").edges += edges;
    }

    /// Keep the deepest sibling. A list contributes one path per item,
    /// independently of the number of items.
    pub(super) fn merge(&mut self) {
        let right = self.pop();
        let left = self.pop();
        if left.children.is_none() && right.children.is_none() {
            self.push(left.edges.max(right.edges));
        } else {
            self.defer([left, right]);
        }
    }

    /// A binary operator adds an edge to both children before balancing.
    pub(super) fn binary(&mut self) {
        self.merge();
        self.wrap(1);
    }

    /// Complete the left operand before an operator of equal or lower
    /// precedence. Zero ends the expression and reduces all pending pairs.
    pub(super) fn reduce(&mut self, pending: &mut Vec<u8>, precedence: u8) {
        while pending.last().is_some_and(|&p| p >= precedence) {
            pending.pop();
            self.binary();
        }
    }

    fn defer(&mut self, children: [Height; 2]) -> usize {
        let index = self.deferred.len();
        self.deferred.push(children);
        self.operands.push(Height {
            edges: 0,
            children: Some(index),
        });
        index
    }

    /// The work list fills this slot once it has parsed the body. Its
    /// enclosing expression may already have been reduced by then.
    pub(super) fn begin_case(&mut self) -> usize {
        self.defer([Height::default(); 2])
    }

    /// The CASE node is the parent of its base, WHENs and ELSE expression.
    pub(super) fn finish_case(&mut self, index: usize) {
        self.wrap(1);
        self.deferred[index][0] = self.pop();
    }

    /// UNION owns its ORDER BY and LIMIT but walks only its arms
    /// (sqlparser v0.1.0, ast.go:458-467).
    pub(super) fn discard_union_tail(&mut self) {
        self.pop();
    }

    /// Resolve deferred maxima with the same heap stack. Each deferred
    /// branch has one parent, so even nested CASE chains take linear work.
    pub(super) fn too_deep(mut self) -> bool {
        debug_assert_eq!(self.operands.len(), 1);
        while let Some(height) = self.operands.pop() {
            if height.edges >= MAX_AST_DEPTH {
                return true;
            }
            if let Some(index) = height.children {
                for mut child in self.deferred[index] {
                    child.edges += height.edges;
                    self.operands.push(child);
                }
            }
        }
        false
    }
}
