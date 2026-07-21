//! Phase 3 tests: safety — the election restriction (§5.4.1).
//!
//! These tests seed nodes with divergent logs and assert that a candidate with
//! a *stale* log cannot collect votes, while an up-to-date one can. Without the
//! up-to-date check in `handle_request_vote`, the stale-candidate tests would
//! fail — and a stale leader could later truncate committed entries.

use std::sync::Arc;

use raft_phase3::memory_transport::MemoryTransport;
use raft_phase3::node::RaftNode;
use raft_phase3::rpc::RequestVoteArgs;
use raft_phase3::transport::{Event, Message};
use raft_phase3::{LogEntry, Term};

// In Phase 3 a log entry's command is plain bytes (the `Command` enum arrives in
// Phase 7), so we seed with an empty `Vec<u8>`.
fn entry(term: Term) -> LogEntry {
    LogEntry {
        term,
        command: vec![],
    }
}

/// Build a node with a preloaded log/term and return it plus its transport.
fn seeded(id: u64, n: u64, term: Term, log: Vec<LogEntry>) -> (RaftNode, Arc<MemoryTransport>) {
    let t = Arc::new(MemoryTransport::new());
    let peers: Vec<u64> = (0..n).collect();
    let mut node = RaftNode::new(id, peers, t.clone());
    node.seed_for_test(term, log);
    (node, t)
}

/// Extract vote_granted from the single reply the node emitted.
fn granted(t: &MemoryTransport) -> bool {
    let sent = t.drain();
    assert_eq!(sent.len(), 1, "expected exactly one reply");
    match &sent[0].1 {
        Message::RequestVoteReply(r) => r.vote_granted,
        other => panic!("expected RequestVoteReply, got {other:?}"),
    }
}

#[test]
fn grants_vote_to_candidate_with_longer_log_same_term() {
    // Voter has [t1]. Candidate has [t1, t1] (longer, same last term) -> grant.
    let (mut voter, t) = seeded(0, 3, 1, vec![entry(1)]);
    voter.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 2,
            candidate_id: 1,
            last_log_index: 2,
            last_log_term: 1,
        }),
    });
    assert!(granted(&t), "longer log at same term is up-to-date");
}

#[test]
fn denies_vote_to_candidate_with_shorter_log_same_term() {
    // Voter has [t1, t1]. Candidate has only [t1] -> stale -> deny.
    let (mut voter, t) = seeded(0, 3, 1, vec![entry(1), entry(1)]);
    voter.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 2,
            candidate_id: 1,
            last_log_index: 1,
            last_log_term: 1,
        }),
    });
    assert!(!granted(&t), "shorter log at same term is stale");
}

#[test]
fn denies_vote_to_candidate_with_lower_last_term() {
    // Voter's last entry is term 2. Candidate's last entry is term 1, even
    // though its log is longer -> higher term wins the comparison -> deny.
    let (mut voter, t) = seeded(0, 3, 2, vec![entry(1), entry(2)]);
    voter.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 3,
            candidate_id: 1,
            last_log_index: 5,     // longer...
            last_log_term: 1,      // ...but older last term
        }),
    });
    assert!(!granted(&t), "lower last term loses regardless of length");
}

#[test]
fn grants_vote_to_candidate_with_higher_last_term() {
    // Voter's last entry term 1; candidate's last entry term 2 -> grant even
    // if candidate's log is shorter.
    let (mut voter, t) = seeded(0, 3, 1, vec![entry(1), entry(1), entry(1)]);
    voter.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 2,
            candidate_id: 1,
            last_log_index: 1,
            last_log_term: 2,
        }),
    });
    assert!(granted(&t), "higher last term is up-to-date");
}

#[test]
fn equal_logs_grant() {
    // Identical last (term, index) -> "at least as up-to-date" -> grant.
    let (mut voter, t) = seeded(0, 3, 1, vec![entry(1), entry(1)]);
    voter.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 2,
            candidate_id: 1,
            last_log_index: 2,
            last_log_term: 1,
        }),
    });
    assert!(granted(&t), "equal logs count as up-to-date");
}

#[test]
fn stale_candidate_cannot_win_against_up_to_date_majority() {
    // The end-to-end point: a candidate missing a committed entry is denied by
    // nodes that have it, so it cannot assemble a majority. Voters 0 and 1 hold
    // [t1, t2]; the stale candidate (node 2) has only [t1].
    let voters: Vec<(RaftNode, Arc<MemoryTransport>)> = (0..2)
        .map(|id| seeded(id, 3, 2, vec![entry(1), entry(2)]))
        .collect();

    let mut denials = 0;
    for (mut voter, t) in voters {
        voter.step(Event::Message {
            from: 2,
            msg: Message::RequestVote(RequestVoteArgs {
                term: 3,
                candidate_id: 2,
                last_log_index: 1,
                last_log_term: 1,
            }),
        });
        if !granted(&t) {
            denials += 1;
        }
    }
    assert_eq!(denials, 2, "both up-to-date voters reject the stale candidate");
}
