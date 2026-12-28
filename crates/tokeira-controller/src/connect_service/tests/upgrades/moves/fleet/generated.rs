//! Replayable event sequences. The words select actors, controllers and
//! operations independently of the iteration order of the controller maps.

use proptest::prelude::*;
use tokio::runtime::Builder;

use super::*;

impl Fleet {
    async fn event(&mut self, word: u32, legacy: bool) {
        let [kind, actor, which, delay] = word.to_le_bytes();
        let i = usize::from(actor) % self.nodes.len();
        let host = usize::from(which) % self.hosts.len();
        let destination =
            usize::from(which) % (self.hosts.len() + usize::from(legacy && i < self.old));
        for _ in 0..delay % 9 {
            self.step(host, false).await;
        }
        let live = self.nodes[i].alive;
        let linked = self.nodes[i].link.is_some();
        let take = self.nodes[i]
            .takes
            .iter()
            .filter(|(_, t)| **t != Take::Hung)
            .map(|(&s, &t)| (s, t))
            .collect::<Vec<_>>();
        let chosen = take.get(usize::from(which) % take.len().max(1)).copied();
        let op = kind % 40;
        match op {
            0 | 1 => self.connect(i, destination).await,
            2 | 3 if live => self.leave(i, op == 2).await,
            4 if linked && i < self.old => {
                // A failed release closes the old stream, leaving the lease.
                self.lossless = false;
                self.disconnect(i).await;
                self.nodes[i].reconnect = Some((Instant::now() + RECONNECT, destination));
            }
            5 | 6 if linked && self.nodes[i].delayed.is_none() => {
                let beat = self.nodes[i].heartbeat();
                self.nodes[i].delayed = Some(beat);
            }
            7 | 8 if linked => self.send(i).await,
            9 | 10 => self.restart(host, op == 10).await,
            11 => self.store.hold.store(true, SeqCst),
            12 => self.store.release.notify_waiters(),
            13 | 14 => {
                if op == 13 {
                    self.store.fail.store(true, SeqCst);
                } else {
                    self.store.lose_reply.store(true, SeqCst);
                }
            }
            15 => self.claim(true),
            16 => self.claim(false),
            17..=20 if i >= self.old && live => {
                if !self.nodes[i].pending_record {
                    self.read(i).await;
                }
                if self.nodes[i].pending_record && op != 17 {
                    let result = match op {
                        18 => Write::Fail,
                        19 => Write::LoseReply,
                        _ => Write::Commit,
                    };
                    self.record(i, result).await;
                }
            }
            21..=24 => self.step(host, false).await,
            25..=27 if i < self.old => {
                if let Some(s) = self.nodes[i].asked.first().copied() {
                    self.release(i, s).await;
                    self.send(i).await;
                }
            }
            28..=35 if chosen.is_some() => {
                let (s, t) = chosen.unwrap();
                if i >= self.old
                    && op == 28
                    && self.nodes[self.old..]
                        .iter()
                        .any(|n| n.alive && !n.takes.contains_key(&s))
                    && !self
                        .nodes
                        .iter()
                        .any(|n| n.takes.get(&s) == Some(&Take::Hung))
                {
                    // A commit without a reply earns no renewals. The
                    // heartbeat continues to report this take indefinitely.
                    self.lossless = false;
                    self.nodes[i].held.remove(&s);
                    self.nodes[i].takes.insert(s, Take::Hung);
                } else if self.nodes[i].names_takes() && op <= 31 {
                    self.finish(i, s, TakeOutcome::Failed(s, "recovery failed".into()))
                        .await;
                } else if t == Take::Offered {
                    self.commit(i, s).await;
                } else {
                    self.finish(i, s, TakeOutcome::Serves(s)).await;
                }
            }
            _ => self.recover().await,
        }
        yield_now().await;
        self.check().await;
    }

    async fn run(&mut self, legacy: bool, layout: &[u8], events: &[u32]) {
        // A lapsed initial row belongs to a previous incarnation.
        for s in 0..self.shards {
            if layout[s as usize].is_multiple_of(6) {
                let owner = self.nodes.len() + s as usize;
                self.take_as_old(ShardId(s), owner).await;
            }
        }
        advance(LEASE).await;
        self.next_heartbeat = Instant::now() + NORMAL;
        for (host, due) in self.due.iter_mut().enumerate() {
            *due = Instant::now() + PASS * (1 + u32::from(layout[host] % 20));
        }
        for s in 0..self.shards {
            let b = layout[s as usize];
            if b % 6 >= 2 {
                self.start_old(s, usize::from(b / 6) % self.old).await;
            }
        }
        for i in 0..self.nodes.len() {
            let choices = self.hosts.len() + usize::from(legacy && i < self.old);
            self.connect(i, usize::from(layout[24 + i]) % choices).await;
        }
        // Start some sequences at the point of recording or in flight,
        // so failures reach both sides of the first mark.
        if layout[33].is_multiple_of(2) {
            let until = Instant::now() + LEASE + NORMAL;
            while Instant::now() < until {
                self.step(0, false).await;
            }
            if layout[33].is_multiple_of(4) {
                for i in self.old..self.nodes.len() {
                    if self.nodes[i].pending_record {
                        self.record(i, Write::Commit).await;
                        break;
                    }
                }
                let until = Instant::now() + NORMAL * 3;
                while Instant::now() < until
                    && self.nodes[..self.old].iter().all(|n| n.asked.is_empty())
                    && self.nodes[self.old..].iter().all(|n| n.takes.is_empty())
                {
                    self.step(0, false).await;
                }
                // Exercise the boundary both before and after the lease
                // commits, even in fleets that would recover in one pass.
                for i in 0..self.old {
                    for s in self.nodes[i].asked.clone() {
                        self.release(i, s).await;
                    }
                }
                self.step(0, false).await;
                if let Some((i, s)) = (self.old..self.nodes.len())
                    .find_map(|i| self.nodes[i].takes.keys().next().map(|s| (i, *s)))
                {
                    if layout[33] & 4 != 0 {
                        self.commit(i, s).await;
                    }
                    if self.nodes[i].takes.contains_key(&s) {
                        if layout[33] & 8 != 0 && self.nodes.len() > self.old + 1 {
                            self.lossless = false;
                            self.nodes[i].held.remove(&s);
                            self.nodes[i].takes.insert(s, Take::Hung);
                        } else {
                            self.finish(i, s, TakeOutcome::Failed(s, "take failed".into()))
                                .await;
                        }
                    }
                }
            }
        }
        for &word in events {
            self.event(word, legacy).await;
        }
        // End the fault sequence with the prerequisites for progress.
        // A node cannot answer its own hung take or acquire it twice. Two of
        // them can each hold the only place that the other's shard could get.
        let hangs = |n: &Actor| n.takes.values().any(|t| *t == Take::Hung);
        let new = &self.nodes[self.old..];
        if new.iter().any(|n| n.alive) && new.iter().all(|n| !n.alive || hangs(n)) {
            let other = match new.iter().position(|n| !n.alive) {
                Some(lost) => self.old + lost,
                None => {
                    self.leave(self.old, false).await;
                    self.old
                }
            };
            self.connect(other, 0).await;
        }
        // Before the first mark the operator must supply enough new
        // nodes or retire excess old ones. A smaller fleet waits by design.
        let active = self.nodes[self.old..].iter().filter(|n| n.alive).count();
        if active > 0 && self.view().await.moved == 0 {
            for i in (0..self.old)
                .filter(|&i| self.nodes[i].alive)
                .skip(active)
                .collect::<Vec<_>>()
            {
                self.leave(i, true).await;
            }
        }
        self.converge().await;
    }
}

fn paused(run: impl Future<Output = ()>) {
    Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(run);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, max_shrink_iters: 64, ..ProptestConfig::default() })]
    // Feature: online-upgrades, Property 8: Shards move one way, whichever controllers run
    // Every snapshot preserves capacity and ownership, and healthy survivors finish the move.
    #[test]
    fn shards_move_one_way_whichever_controllers_run(
        controllers in 1..=3usize, legacy in any::<bool>(), old in 1..=4usize,
        new in 1..=5usize, shards in 1..=24u32,
        layout in prop::collection::vec(any::<u8>(),34),
        events in prop::collection::vec(any::<u32>(),64..=80)
    ) {
        paused(async {
            let mut fleet = Fleet::new(old,new,controllers,shards).await;
            fleet.run(legacy,&layout,&events).await;
        });
    }

    // Feature: online-upgrades, Property 8: Shards move one way, whichever controllers run
    // The same holds once this release's nodes are the old ones. Their takes outlast a
    // stream and can fail, and each lease that they give up has a mark already.
    #[test]
    fn shards_leave_the_nodes_of_this_release_one_way(
        controllers in 1..=3usize, old in 1..=4usize, new in 1..=5usize, shards in 1..=24u32,
        layout in prop::collection::vec(any::<u8>(),34),
        events in prop::collection::vec(any::<u32>(),64..=80)
    ) {
        paused(async {
            let mut fleet = Fleet::upgrade_of(DATA_VERSION,old,new,controllers,shards).await;
            fleet.run(false,&layout,&events).await;
        });
    }
}
