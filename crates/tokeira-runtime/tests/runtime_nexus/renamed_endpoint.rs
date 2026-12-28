//! Operations whose endpoint gets another name while they are under way.
//!
//! The scheduled event has the endpoint's ID, so that the calls follow the endpoint
//! and not its name (components/nexusoperations/executors.go:933-942 @ v1.32.0).

use super::*;

const QUEUE: &str = "nexus-q";

fn at(url: &str) -> NexusEndpointSpecTarget {
    NexusEndpointSpecTarget::External { url: url.into() }
}

impl World {
    async fn rename(&self, name: &str, to: &str) -> Result<()> {
        let store = &self.endpoints.endpoints;
        let found = store.find_by_name(name).await?.expect("it is there");
        let spec = NexusEndpointSpec {
            name: to.into(),
            ..found.spec
        };
        store.update(&found.id, found.version, spec, 2).await?;
        Ok(())
    }

    /// Stop the answers of the store, and wait until no node has an endpoint in memory.
    async fn silence(&self) {
        self.endpoints.silent.store(true, Ordering::SeqCst);
        pass(Duration::from_secs(2)).await;
    }

    fn answer(&self) {
        self.endpoints.silent.store(false, Ordering::SeqCst);
    }

    /// A cancel and a start of the endpoint "payments" that no node has sent yet, for
    /// the store doesn't answer.
    async fn due(&self, node: &Node) -> Result<[RunKey; 2]> {
        let commands = || vec![call("op", "payments", None)];
        let started = self.run(node, "started", commands()).await?;
        until(async || self.started(&[started]).await == 1).await;
        self.silence().await;
        self.request_cancel(node, started).await?;
        let scheduled = self.run(node, "scheduled", commands()).await?;
        Ok([started, scheduled])
    }

    async fn both_arrive(&self, [canceled, scheduled]: [RunKey; 2]) -> Duration {
        until(async || {
            self.tells(canceled, is_canceled).await && self.tells(scheduled, is_started).await
        })
        .await
    }

    /// Where the last start and the last cancel went.
    fn addresses(&self) -> [String; 2] {
        let handler = self.client.state.lock().unwrap();
        let start = &handler.start_calls.last().expect("a start").0;
        let cancel = &handler.cancel_calls.last().expect("a cancel").0;
        [start.clone(), cancel.clone()]
    }
}

#[derive(Clone, Copy, Debug)]
enum Change {
    /// The name is free afterwards.
    Renamed,
    /// Another endpoint has the name afterwards.
    Replaced,
    /// The endpoint is gone, and a new one has its name.
    CreatedAgain,
}

#[tokio::test(start_paused = true)]
async fn the_calls_of_an_operation_follow_its_endpoint() -> Result<()> {
    for (change, events_have_ids, expected) in [
        (Change::Renamed, true, "http://payments"),
        (Change::Replaced, true, "http://payments"),
        (Change::CreatedAgain, true, "http://other"),
        // An event of 0.9.1 has nothing but the name.
        (Change::Replaced, false, "http://other"),
        (Change::CreatedAgain, false, "http://other"),
    ] {
        let mut world = World::new(1);
        world.events_have_ids = events_have_ids;
        let node = world.node("node", [0]).await?;
        world.create("payments").await?;
        let runs = world.due(&node).await?;
        match change {
            Change::Renamed | Change::Replaced => world.rename("payments", "billing").await?,
            Change::CreatedAgain => world.delete("payments").await?,
        }
        if !matches!(change, Change::Renamed) {
            world.create_for("payments", at("http://other")).await?;
        }
        assert_eq!(world.client.snapshot(), (1, 0));
        // While the name has the right endpoint, nobody asks for the ID.
        let asked = |looks: BTreeMap<String, _>| looks.into_keys().collect::<Vec<_>>();
        assert_eq!(asked(world.looks()), ["payments"]);
        world.answer();
        world.both_arrive(runs).await;
        assert_eq!(asked(world.looks()).len(), 1 + usize::from(events_have_ids));
        assert_eq!(world.client.snapshot(), (2, 1));
        assert_eq!(
            world.addresses(),
            [expected; 2],
            "{change:?}, {events_have_ids}"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_call_goes_to_workers_only_if_its_own_endpoint_has_them() -> Result<()> {
    for own_has_workers in [false, true] {
        let world = World::new(1);
        let before = world.node("before", [0]).await?;
        let workers = NexusEndpointSpecTarget::Worker {
            namespace_name: String::new(),
            namespace_id: world.ns.0.to_string(),
            task_queue: QUEUE.into(),
        };
        let (own, other) = if own_has_workers {
            (workers, at("http://other"))
        } else {
            (at("http://own"), workers)
        };
        world.create_for("payments", own).await?;
        world.silence().await;
        // 120 calls, and an endpoint's workers get 100 at once.
        for caller in 0..6 {
            let calls = (0..20).map(|index| call(&format!("op-{index}"), "payments", None));
            world
                .run(&before, &format!("caller-{caller}"), calls.collect())
                .await?;
        }
        world.rename("payments", "billing").await?;
        world.create_for("payments", other).await?;
        world.give_up(&before, "before", 0).await?;
        world.answer();
        // This node hasn't tried any of them yet, so it doesn't pause before a call.
        let after = world.node("after", [0]).await?;

        let broker = after.nexus_task_broker();
        // A call that nobody answers gives its place back after 10 seconds.
        let end = Instant::now() + Duration::from_secs(8);
        let task = async || {
            let wait = end.saturating_duration_since(Instant::now());
            broker
                .poll(world.ns, TaskQueueName(QUEUE.into()), wait)
                .await
        };
        let mut tasks = 0;
        while let Some(task) = task().await {
            // The worker hears the name of now, and not that of the operation
            // (service/frontend/nexus_operation_http_handler.go:258 @ v1.32.0).
            assert!(matches!(
                task.request,
                NexusTaskRequest::StartOperation { endpoint, .. } if endpoint == "billing"
            ));
            tasks += 1;
        }
        let handler = world.client.state.lock().unwrap();
        let sent = &handler.start_calls;
        assert!(sent.iter().all(|call| call.0 == "http://own"));
        let expected = if own_has_workers { (100, 0) } else { (0, 120) };
        assert_eq!((tasks, sent.len()), expected);
    }
    Ok(())
}

// An endpoint for the operation is there all the time: first its own under another name, and
// then another one under the operation's name. Between the two, one look has missed the name
// and the next one finds the ID gone.
#[tokio::test(start_paused = true)]
async fn a_name_that_changes_hands_between_two_looks_is_found() -> Result<()> {
    for cancels in [false, true] {
        let world = World::new(1);
        let node = world.node("node", [0]).await?;
        world.create("payments").await?;
        let commands = vec![call("op", "payments", None)];
        let run = if cancels {
            let run = world.run(&node, "caller", commands).await?;
            until(async || world.started(&[run]).await == 1).await;
            world.silence().await;
            world.request_cancel(&node, run).await?;
            run
        } else {
            world.silence().await;
            world.run(&node, "caller", commands).await?
        };
        world.rename("payments", "billing").await?;
        let own = world.endpoints.endpoints.find_by_name("billing").await?;
        let own = own.expect("it is there");
        let other = NexusEndpointSpec {
            name: "payments".into(),
            target: at("http://other"),
            ..own.spec
        };
        *world.endpoints.after_a_miss.lock().unwrap() = Some((own.id, other));

        world.answer();
        let arrived = if cancels { is_canceled } else { is_started };
        until(async || world.tells(run, arrived).await).await;
        assert!(world.endpoints.after_a_miss.lock().unwrap().is_none());
        let handler = world.client.state.lock().unwrap();
        let address = if cancels {
            &handler.cancel_calls[0].0
        } else {
            &handler.start_calls[0].0
        };
        assert_eq!(address, "http://other");
    }
    Ok(())
}

// A reset copies the event as it is, so the new run knows what the old one knew.
#[tokio::test(start_paused = true)]
async fn a_cancel_after_a_reset_follows_the_endpoint_too() -> Result<()> {
    for (events_have_ids, expected) in [(true, "http://payments"), (false, "http://other")] {
        let mut world = World::new(1);
        world.events_have_ids = events_have_ids;
        let node = world.node("node", [0]).await?;
        world.create("payments").await?;
        let run = world
            .run(&node, "caller", vec![call("op", "payments", None)])
            .await?;
        until(async || world.started(&[run]).await == 1).await;
        world.decide(&node, "caller", vec![]).await?;
        let history = world.store.read_history(run, 0, 256).await?;
        let completed = |kind: &_| matches!(kind, HistoryEventKind::WorkflowTaskCompleted { .. });
        let last = history.iter().rfind(|event| completed(&event.kind));
        let now = world.clock.now();
        let reset = node
            .reset_workflow(
                ExecutionRef {
                    namespace_id: world.ns,
                    workflow_id: WorkflowId("caller".into()),
                    run_id: Some(world.state(run).await.run_id),
                },
                ResetRequest {
                    fork_event_id: last.expect("a decision").event_id,
                    new_run_id: RunId::new(),
                    reason: "keep the operation".into(),
                    request: RequestContext {
                        request_id: RequestId("reset".into()),
                        ..RequestContext::unattributed(now)
                    },
                    reapply_exclude_signal: false,
                    reapply_exclude_update: false,
                    reapply_exclude_nexus: false,
                    reapply_exclude_all: false,
                    post_reset_options: vec![],
                    expected_current_run_key: None,
                    now,
                },
            )
            .await?;
        world.rename("payments", "billing").await?;
        world.create_for("payments", at("http://other")).await?;
        pass(Duration::from_secs(2)).await;

        let successor = reset.successor_run_key;
        world.request_cancel(&node, successor).await?;
        until(async || world.tells(successor, is_canceled).await).await;
        assert_eq!(world.addresses(), ["http://payments", expected]);
    }
    Ok(())
}

// After an upgrade others can wait for the old name. This operation's endpoint is there
// all the same, also for a node that has just got the shard.
#[tokio::test(start_paused = true)]
async fn a_renamed_endpoint_takes_its_operations_out_of_the_wait_for_its_old_name() -> Result<()> {
    for moved in [false, true] {
        for waits_for in ["payments", "refunds"] {
            let mut world = World::after_0_9_1(1).await;
            let mut node = world.node("before", [0]).await?;
            world.create("payments").await?;
            world.events_have_ids = true;
            let runs = world.pausing(&node).await?;
            world.events_have_ids = false;
            world.rename("payments", "billing").await?;
            pass(Duration::from_secs(2)).await;
            let older = world
                .run(&node, "older", vec![call("op", waits_for, None)])
                .await?;
            world.finish_upgrade().await?;
            if moved {
                world.give_up(&node, "before", 0).await?;
                node = world.node("after", [0]).await?;
            }
            let waits = |name| node.nexus_task_broker().is_endpoint_missing(name);
            until(async || waits(waits_for)).await;
            let waiting = world.state(older).await;

            world.accept_calls();
            let took = world.both_arrive(runs).await;
            assert!(took <= Duration::from_secs(20), "{took:?}");
            assert_eq!(world.addresses(), ["http://payments"; 2]);
            assert_eq!(world.state(older).await, waiting);
            assert!(waits(waits_for));
            assert_eq!(waits("payments"), waits_for == "payments");

            world.create_for(waits_for, at("http://other")).await?;
            let took = until(async || world.tells(older, is_started).await).await;
            assert!(took <= NEXT_LOOK, "{took:?}");
            assert_eq!(world.addresses()[0], "http://other");
        }
    }
    Ok(())
}
