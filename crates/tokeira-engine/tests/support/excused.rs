//! The failed calls that a live test beside 0.9.1 excuses, in one place for
//! every test that judges them.
//!
//! A change of the schema makes the open transactions of every node conflict.
//! 0.9.1 passes that on to its clients as INTERNAL, in the two ways of
//! [`Kind`]. It can't be repaired any more, so a few such answers are
//! bearable, and only while the schema changes. This release hides the
//! conflict from its clients. So the caller has to know which release a node
//! is of: from a node of this release neither answer is ever excused.
//!
//! A node that a test stops takes its connections with it. That is the test's
//! own doing, and [`lost_connection`] tells it from an answer.

use std::{collections::BTreeMap, error::Error as _, net::SocketAddr, time::Duration};

use tokio::{io::AsyncReadExt as _, net::TcpListener};
use tonic::Status;

/// How many such answers one node may give, of both kinds together. An SDK
/// doesn't repeat a call after INTERNAL, so for the client each has failed.
pub(crate) const LIMIT: usize = 5;
/// How long after the last schema change a node of 0.9.1 can still find it out
/// by a conflict. A session does so at its first use, and the pool hands its
/// 50 sessions out in turn (`ready` in
/// `crates/tokeira-storage/src/dsql/reservoir.rs @ v0.9.1`), so under load each
/// is used again within seconds.
pub(crate) const TAIL: Duration = Duration::from_secs(15);

/// How 0.9.1 passes a conflict with the changing schema on to a client. After
/// either answer nothing was written, so the same request can be sent again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    /// The conflict of a statement that nothing repeats, with DSQL's code.
    Conflict,
    /// A lane repeated the transition until its retries were used up. The text
    /// has no code (`crates/tokeira-runtime/src/lane.rs @ v0.9.1`).
    Exhausted,
}

impl Kind {
    pub(crate) const ALL: [Self; 2] = [Self::Conflict, Self::Exhausted];

    /// What the message of an INTERNAL answer says. The caller has checked the
    /// status.
    pub(crate) fn of(message: &str) -> Option<Self> {
        if message.contains("lane OCC retry exhausted") {
            Some(Self::Exhausted)
        } else if message.contains("OC001") {
            Some(Self::Conflict)
        } else {
            None
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Conflict => "INTERNAL with OC001",
            Self::Exhausted => "INTERNAL after the last retry",
        }
    }
}

/// How many answers of each kind each node gave.
#[derive(Clone, Debug, Default)]
pub(crate) struct Tally(BTreeMap<String, BTreeMap<Kind, usize>>);

impl Tally {
    pub(crate) fn count(&mut self, node: &str, kind: Kind) {
        let node = self.0.entry(node.to_owned()).or_default();
        *node.entry(kind).or_default() += 1;
    }

    /// The numbers of one node, in the order of [`Kind::ALL`].
    pub(crate) fn of(&self, node: &str) -> [usize; 2] {
        let counts = self.0.get(node);
        Kind::ALL.map(|kind| {
            counts
                .and_then(|counts| counts.get(&kind))
                .copied()
                .unwrap_or_default()
        })
    }

    /// The numbers of one node in words, zeros too.
    pub(crate) fn told(&self, node: &str) -> String {
        let [conflict, exhausted] = Kind::ALL.map(Kind::name);
        let [conflicts, exhaustions] = self.of(node);
        format!("{conflict}: {conflicts}, {exhausted}: {exhaustions}")
    }

    /// Says so if one node gave more of them than [`LIMIT`].
    pub(crate) fn too_many(&self, node: &str) -> Option<String> {
        let all: usize = self.of(node).iter().sum();
        (all > LIMIT).then(|| {
            format!(
                "{node} failed {all} calls by the schema ({})",
                self.told(node)
            )
        })
    }
}

/// Whether the connection ended before the answer. Only a status that the
/// client made itself has a cause: one that a server sent is a code and a
/// text. The code says too little, because it depends on where the connection
/// broke (`Status::from_error`, tonic 0.14).
pub(crate) fn lost_connection(status: &Status) -> bool {
    status.source().is_some()
}

/// A server that ends every connection once it has a whole request, as one
/// does that is killed while it works on a call.
pub(crate) async fn cutting_server() -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                // HTTP/2: 24 bytes of preface, and then frames that begin with
                // three bytes of length and one of type.
                socket.read_exact(&mut [0; 24]).await?;
                loop {
                    let mut frame = [0; 9];
                    socket.read_exact(&mut frame).await?;
                    let length = u32::from_be_bytes([0, frame[0], frame[1], frame[2]]);
                    let mut rest = vec![0; length as usize];
                    socket.read_exact(&mut rest).await?;
                    // DATA carries the message, which is the last part.
                    if frame[3] == 0 {
                        return std::io::Result::Ok(());
                    }
                }
            });
        }
    });
    Ok(address)
}

#[test]
fn a_node_may_fail_five_calls_of_both_kinds_together() {
    let texts = [
        (
            "error returned from database: schema has been updated by another transaction (OC001)",
            Some(Kind::Conflict),
        ),
        (
            "lane OCC retry exhausted after 6 conflicts for RunKey(r): DSQL serialization conflict",
            Some(Kind::Exhausted),
        ),
        ("storage unavailable", None),
        ("OC000", None),
    ];
    for (text, kind) in texts {
        assert_eq!(Kind::of(text), kind, "{text}");
    }
    let mut tally = Tally::default();
    for kind in [Kind::Conflict, Kind::Exhausted, Kind::Conflict] {
        tally.count("a", kind);
        tally.count("b", kind);
    }
    tally.count("a", Kind::Exhausted);
    tally.count("a", Kind::Exhausted);
    assert_eq!((tally.of("a"), tally.of("b")), ([2, 3], [2, 1]));
    assert_eq!(tally.of("c"), [0, 0]);
    assert_eq!(tally.too_many("a"), None);
    tally.count("a", Kind::Conflict);
    let wrong = tally.too_many("a").expect("six are too many");
    assert_eq!(
        wrong,
        "a failed 6 calls by the schema (INTERNAL with OC001: 3, INTERNAL after the last retry: 3)"
    );
    assert_eq!(tally.too_many("b"), None);
}
