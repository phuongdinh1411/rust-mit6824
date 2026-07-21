//! Phase 1 tests: leader election, driven purely by feeding events to a node.
//!
//! No threads. Each test constructs a node, calls `step(...)` with events, and
//! inspects the messages it emitted via the `MemoryTransport`. This is the big
//! win of the single-owner, event-driven design: the whole protocol is
//! testable as a synchronous function.

use std::sync::Arc;

use raft_phase1::memory_transport::MemoryTransport;
use raft_phase1::node::RaftNode;
use raft_phase1::rpc::{AppendEntriesArgs, RequestVoteArgs, RequestVoteReply};
use raft_phase1::transport::{Event, Message};
use raft_phase1::Role;

/// Helper: build a node in a cluster of `n` nodes (ids 0..n), returning the
/// node and a handle to its transport so we can inspect sent messages.
fn make_node(id: u64, n: u64) -> (RaftNode, Arc<MemoryTransport>) {
    let transport = Arc::new(MemoryTransport::new());
    let peers: Vec<u64> = (0..n).collect();
    let node = RaftNode::new(id, peers, transport.clone());
    (node, transport)
}

#[test]
fn starts_as_follower_at_term_zero() {
    let (node, _t) = make_node(0, 3);
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.current_term(), 0);
}

#[test]
fn election_timeout_makes_candidate_and_requests_votes() {
    let (mut node, transport) = make_node(0, 3);

    node.step(Event::ElectionTimeout);

    // Became a candidate in term 1.
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.current_term(), 1);

    // Sent RequestVote to the other two peers (1 and 2), not to itself.
    let sent = transport.drain();
    assert_eq!(sent.len(), 2, "should request votes from both peers");
    for (to, msg) in &sent {
        assert!(*to == 1 || *to == 2);
        match msg {
            Message::RequestVote(args) => {
                assert_eq!(args.term, 1);
                assert_eq!(args.candidate_id, 0);
            }
            other => panic!("expected RequestVote, got {other:?}"),
        }
    }
}

#[test]
fn wins_election_on_majority_and_sends_heartbeats() {
    let (mut node, transport) = make_node(0, 3);

    node.step(Event::ElectionTimeout); // -> candidate, term 1, self-vote (1/2)
    let _ = transport.drain(); // discard the vote requests

    // One peer grants the vote -> that's 2 of 3 = majority -> leader.
    node.step(Event::Message {
        from: 1,
        msg: Message::RequestVoteReply(RequestVoteReply {
            term: 1,
            vote_granted: true,
        }),
    });

    assert_eq!(node.role(), Role::Leader);

    // On becoming leader it broadcasts heartbeats (empty AppendEntries).
    let sent = transport.drain();
    assert_eq!(sent.len(), 2);
    for (_to, msg) in &sent {
        match msg {
            Message::AppendEntries(args) => {
                assert_eq!(args.term, 1);
                assert!(args.entries.is_empty(), "heartbeat has no entries");
            }
            other => panic!("expected AppendEntries heartbeat, got {other:?}"),
        }
    }
}

#[test]
fn does_not_win_without_majority() {
    let (mut node, transport) = make_node(0, 5); // majority is 3
    node.step(Event::ElectionTimeout); // self-vote: 1/3
    let _ = transport.drain();

    // Only one more vote -> 2/3, not enough.
    node.step(Event::Message {
        from: 1,
        msg: Message::RequestVoteReply(RequestVoteReply {
            term: 1,
            vote_granted: true,
        }),
    });

    assert_eq!(node.role(), Role::Candidate, "2 of 5 is not a majority");
}

#[test]
fn grants_vote_once_per_term() {
    let (mut node, transport) = make_node(0, 3);

    // Candidate 1 asks for a vote in term 1.
    node.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 1,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        }),
    });

    // Candidate 2 asks in the same term.
    node.step(Event::Message {
        from: 2,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 1,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        }),
    });

    let sent = transport.drain();
    // Two replies. First granted (to 1), second denied (to 2).
    let granted: Vec<bool> = sent
        .iter()
        .map(|(_to, m)| match m {
            Message::RequestVoteReply(r) => r.vote_granted,
            other => panic!("expected reply, got {other:?}"),
        })
        .collect();
    assert_eq!(granted, vec![true, false], "one vote per term");
}

#[test]
fn higher_term_message_makes_us_step_down() {
    let (mut node, transport) = make_node(0, 3);
    node.step(Event::ElectionTimeout); // candidate, term 1
    let _ = transport.drain();

    // A leader with a higher term appears via heartbeat.
    node.step(Event::Message {
        from: 2,
        msg: Message::AppendEntries(AppendEntriesArgs {
            term: 5,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        }),
    });

    assert_eq!(node.role(), Role::Follower, "step down to follower");
    assert_eq!(node.current_term(), 5, "adopt the higher term");
}

#[test]
fn candidate_steps_down_when_it_hears_a_current_leader() {
    let (mut node, transport) = make_node(0, 3);
    node.step(Event::ElectionTimeout); // candidate, term 1
    let _ = transport.drain();

    // Another node became leader in the SAME term and sends a heartbeat.
    node.step(Event::Message {
        from: 1,
        msg: Message::AppendEntries(AppendEntriesArgs {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        }),
    });

    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.current_term(), 1);
}

#[test]
fn single_node_cluster_elects_itself_immediately() {
    let (mut node, _t) = make_node(0, 1); // majority is 1
    node.step(Event::ElectionTimeout);
    assert_eq!(node.role(), Role::Leader, "sole node wins instantly");
}
