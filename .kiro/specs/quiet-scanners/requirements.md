# Requirements Document

Feature: Background scanners rest when there is nothing to do

## Introduction

A Tokeira server that nobody uses still talks to DSQL all day. One server with 32 shards sends about 20,000 statements a
minute while idle, counted from the code, because each background loop looks at the store on a fixed interval, from ten
times a second to once every two seconds, whether anything has changed or not. DSQL charges for each of them, so an
unused server costs almost as much as a lightly used one. An earlier build was measured on DSQL at 120 DPU and about
21,400 transactions a minute.

Almost all of those looks are safety nets. When a commit creates a timer, a task or an outgoing call, the server that
made the commit already wakes the loop concerned. The fixed interval is there for the case that a wake-up was lost.

This feature lets the loops rest. Each loop looks after many parts: shards, streams, partitions or task queues. While a
part has work, it keeps today's pace. Once a look at it finds nothing, that part sleeps until something wakes it: a
write, a due time, or a safety look. The safety looks start a second apart and spread out to one a minute. Every part
rests by itself, so a server with a little work pays for that work and not for all the parts without any.

Scope:

- a process that runs alone, where every write to the store is its own;
- under a controller, the three loops whose rows only the shard's owner writes: timers, outgoing work and the sticky
  sweep.

Out of scope:

- the loops that [durable-deadlines-immediate-serving](../durable-deadlines-immediate-serving/requirements.md) replaces:
  the rebuild of CHASM timers and the repair of CHASM visibility records;
- the claim of a process running alone, the leases of a fleet and the replacement of database connections. They must
  stay periodic to be safe;
- under a controller, the loops that find what another server wrote. They keep today's pace;
- the removal of old rows, such as finished batches and expired records of worker tasks. It sends about two statements a
  minute;
- the loops of worker compute, which run only where an operator has turned it on.

No public API behaviour changes. No setting is added. The kernel doesn't change (AGENTS.md §2).

## Glossary

- **Loop**: a background task that looks at the store on an interval. The Loops table lists them.
- **Part**: what one statement of a loop looks at: a shard, a stream of outgoing work, a partition or a task queue. A
  loop without such a division has one part.
- **Look**: one read of one part.
- **Pace**: the interval at which a loop looks at a part that has work, which is today's interval.
- **Wake-up**: a signal inside the process that tells a loop to look at one part now.
- **To rest**: to look at a part only on a wake-up, at the next due time that the loop knows for it, or at a safety
  look.
- **Safety look**: a look at a resting part although nothing woke it. The first comes one second after the part's last
  look, or after the loop's pace if that is longer. Each further one waits twice as long as the one before, up to one
  minute. For the last three loops of the table it comes every ten seconds.
- **Statement**: what is sent to DSQL and answered once. Those that begin or end a transaction count too.
- **Idle**: no client call but polls and worker heartbeats, and nothing due, for five minutes.

## Target State

An idle server that runs alone, with workers waiting for tasks, sends fewer than 500 statements a minute, about an
eightieth of today's. Most of those are the safety look over the 256 streams of outgoing work. A server that runs one
small workflow every ten seconds sends fewer than 2,000 for its loops. The first request after a quiet night is served
as fast as any other, because serving never waited for these loops.

Availability: nothing stops answering at any time, and nothing here depends on how much is stored. Three things can
become slower, and only after a fault. Work whose wake-up was lost is found by the next safety look. That is a second or
two after the part was last busy, and at most a minute after a long rest. Today it is found within one or two seconds. A
batch operation that a crash interrupted goes on up to ten seconds after its lease has ended, instead of one. A change
of settings or of a namespace whose answer was lost takes effect within ten seconds, instead of one or two. Besides,
outgoing work that isn't announced to the driver can wait up to a tenth of a second for the next round while other
outgoing work is waiting. If that round has no room for it, it waits for its stream's turn, as today.

## Evidence From Current Code

- **The timer scanner** looks at every shard every 200 ms (`crates/tokeira-runtime/src/scanner.rs`). It also wakes for
  each committed timer: both statements that insert into `timer_bucket` are followed by `TimerWake::changed` or
  `TimerWake::published`. Its comment says that "losing a notification costs at most a full pass".
- **The outbound driver** makes a round every 100 ms, a transaction for each of up to 16 streams
  (`crates/tokeira-runtime/src/outbound/driver.rs`). Commits announce their rows to it, retries have a due time, and
  circuit breakers wake it.
- **The sticky sweep** reads a page for each shard every second
  (`crates/tokeira-runtime/src/workflow_delivery/sweep.rs`).
- **The projectors** read each of four partitions every second and have no wake-up (`IDLE_PAUSE`,
  `crates/tokeira-projection/src/projector.rs`).
- **The schedule driver** looks for due schedules every second and doesn't ask when the next one is due
  (`crates/tokeira-runtime/src/schedule/driver.rs`).
- **Discovery** reads a page every second for each task queue that a worker waits on. It is "how a task is found whose
  push was lost" (`crates/tokeira-runtime/src/discovery.rs`).
- **Three loops look for what other servers wrote**, also where there is no other server: task-queue settings and
  abandoned batches every second (`crates/tokeira-runtime/src/task_queue_config.rs`,
  `crates/tokeira-edge/src/batch_engine/host.rs`), namespaces every two seconds
  (`crates/tokeira-edge/src/namespace_cache/repository.rs`).

Temporal v1.32.0 also refreshes on intervals: its timer queue looks at least every 5 minutes and otherwise at the next
due time (`history.timerProcessorMaxPollInterval`, `common/dynamicconfig/constants.go @ v1.32.0`). How a server finds
its own work isn't visible to a client.

## Loops

| Loop | Pace | What wakes it | Rests alone | Rests in a fleet |
|---|---|---|---|---|
| Timer scanner | 200 ms | A committed timer, the next due time | Yes | Yes |
| Outbound driver | 100 ms | A committed row (new for those that go to another server or a Nexus endpoint), a retry's due time, a circuit breaker | Yes | Yes |
| Sticky sweep | 1 s | A committed sticky task (new), one second later | Yes | Yes |
| Projectors | 1 s | A committed change to a run (new) | Yes | No |
| Schedule driver | 1 s | A written schedule (new), the next due time (new) | Yes | No |
| Workflow and activity discovery | 1 s for each queue | A committed task (new), one second later or when it is due | Yes | No |
| Task-queue settings | 1 s | Nothing. It looks every ten seconds | Yes | No |
| Abandoned batches | 1 s | Nothing. It looks every ten seconds | Yes | No |
| Namespaces | 2 s | Nothing. It looks every ten seconds | Yes | No |

## Requirements

### Requirement 1: What has no work rests

**User Story:** As an operator, I want a server that nobody uses to cost almost nothing, and one with little work to
cost little, so that I can leave it running.

#### Acceptance Criteria

1. WHILE looks at a part find work, THE loop SHALL look at that part at today's pace.
2. WHEN a look at a part finds nothing, had no failure, and no wake-up for the part arrived since it began, THE loop
   SHALL let that part rest.
3. WHILE a part rests, THE loop SHALL make its safety looks.
4. WHEN a part is woken, THE loop SHALL look at that part only. The other parts SHALL go on resting.
5. A commit that makes no work for a loop SHALL NOT wake it. Renewing a claim or a lease and a change on the [fast
   path](../fast-path/requirements.md) are such commits. A change or a repair that writes a waiting workflow task again
   as it was is an exception: it MAY wake the loop that looks for the tasks of that queue.
6. WHILE a server that runs alone is idle, with 32 shards and a worker waiting on one task queue, THE server SHALL send
   fewer than 500 statements a minute to DSQL, those of its claim included and those of the CHASM loops excluded.
7. WHILE the same server runs one workflow with one activity every ten seconds, ITS loops SHALL send fewer than 2,000
   statements a minute.
8. THE number of statements an idle server sends SHALL NOT grow with the runs it stores.

### Requirement 2: Work is never found later than today, unless a wake-up was lost

**User Story:** As a workflow developer, I want timers, tasks and visibility records to be as prompt as before, so that
I don't notice this change.

#### Acceptance Criteria

1. WHEN a commit makes work for a resting part, THE loop SHALL be woken after the commit and SHALL look at that part no
   later than it would have at today's pace. A part that has rested for longer than its pace SHALL be looked at at once.
   While other outgoing work is waiting, a stream of outgoing work MAY wait up to 100 ms for the next round, or for its
   turn, as today, if that round has no room for it. All this SHALL hold too when the commit's answer is late or lost.
   Only a commit that was sent less than 50 ms before that round MAY wait for the one after it if it isn't answered yet.
   The other exception is a commit whose caller has gone away and that the store applies only after its connection was
   closed. THE loop MAY find its work later than at today's pace, by at most the time that passed between the closing
   and the commit, and never by more than a minute. The criterion doesn't apply to the three loops that look every ten
   seconds.
2. WHEN a loop knows the due time of a part's next work, THE loop SHALL look at that time, or as soon after it as its
   pace allows, whether the part rests or not. The timer scanner SHALL look at that time exactly.
3. WHEN a commit happens while a part begins to rest, THE loop SHALL NOT miss it.
4. WHEN a change to a run is committed, ITS visibility record SHALL be written no later than today, whether its
   partition rests or not.
5. WHEN a schedule is due, IT SHALL run no later than today, whether the loop rests or not.

### Requirement 3: Trouble ends the rest

**User Story:** As an operator, I want a server that has trouble to behave as it does today, so that resting never hides
a fault.

#### Acceptance Criteria

1. IF a look, a handover of a task or an outgoing call fails, THEN THE part concerned SHALL go back to today's pace and
   back-off rules until a look at it succeeds and finds nothing.
2. WHEN a process starts, or takes over a shard, THE loops SHALL look at every part before it can rest.
3. WHEN a wake-up is lost, THE next safety look SHALL find the work.
4. THE loops SHALL hold no authoritative state while they rest: a crash SHALL lose nothing.

### Requirement 4: A fleet stays correct

**User Story:** As an operator of several servers, I want each to notice what the others wrote as promptly as today, so
that nothing waits for the wrong server.

#### Acceptance Criteria

1. WHERE a server runs with a controller, ONLY the loops that the Loops table marks for a fleet SHALL rest.
2. WHEN a second process can be writing to the store of a process that ran alone, as during an upgrade, THE loops SHALL
   follow the fleet's column.

### Requirement 5: The effect can be seen and is tested

**User Story:** As an operator, I want to see that a quiet server rests, so that I can explain what it costs.

#### Acceptance Criteria

1. THE server SHALL export, for each loop, how many looks it made and how many of its parts rest.
2. Tests SHALL count the statements for ten minutes with the store in memory, once idle and once under the light load,
   and SHALL fail above the bounds of Requirement 1.6 and 1.7.
3. A test SHALL drop wake-ups at random, on one server and in a fleet, and SHALL show that all work is done.
4. THE cost of an idle server SHALL be measured once on DSQL before and once after, for ten minutes each.
