//! Phase 4 tests: persistence across restart.
//!
//! We simulate a crash+restart by dropping a node and building a fresh one from
//! the SAME `Storage` handle. The persistent fields (term, vote, log) must come
//! back; the volatile ones (role, commit_index) reset. We also verify the
//! file-backed storage round-trips through a real file.

use std::sync::Arc;

use raft_phase4::memory_transport::MemoryTransport;
use raft_phase4::node::RaftNode;
use raft_phase4::rpc::RequestVoteArgs;
use raft_phase4::storage::{FileStorage, MemoryStorage, PersistentState, Storage};
use raft_phase4::transport::{Event, Message};
use raft_phase4::{LogEntry, Role};

fn peers(n: u64) -> Vec<u64> {
    (0..n).collect()
}

#[test]
fn term_and_vote_survive_restart() {
    let storage = Arc::new(MemoryStorage::new());
    let transport = Arc::new(MemoryTransport::new());

    // Node grants a vote to candidate 1 in term 5.
    {
        let mut node =
            RaftNode::with_storage(0, peers(3), transport.clone(), storage.clone());
        node.step(Event::Message {
            from: 1,
            msg: Message::RequestVote(RequestVoteArgs {
                term: 5,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            }),
        });
        assert_eq!(node.current_term(), 5);
        // node dropped here — simulates a crash.
    }

    // Restart: new node, same storage.
    let recovered =
        RaftNode::with_storage(0, peers(3), transport.clone(), storage.clone());
    assert_eq!(recovered.current_term(), 5, "term restored");
    assert_eq!(recovered.role(), Role::Follower, "role resets to follower");

    // Prove the vote was remembered: a DIFFERENT candidate asking in the same
    // term must be denied (we already voted for candidate 1).
    let transport2 = Arc::new(MemoryTransport::new());
    let mut recovered =
        RaftNode::with_storage(0, peers(3), transport2.clone(), storage.clone());
    recovered.step(Event::Message {
        from: 2,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 5,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        }),
    });
    let sent = transport2.drain();
    match &sent[0].1 {
        Message::RequestVoteReply(r) => {
            assert!(!r.vote_granted, "must not vote twice in term 5 after restart");
        }
        other => panic!("expected reply, got {other:?}"),
    }
}

#[test]
fn log_survives_restart() {
    let storage = Arc::new(MemoryStorage::new());
    let transport = Arc::new(MemoryTransport::new());

    {
        let mut node =
            RaftNode::with_storage(0, peers(1), transport.clone(), storage.clone());
        // Single-node cluster: it elects itself and can accept proposals.
        node.step(Event::ElectionTimeout);
        assert_eq!(node.role(), Role::Leader);
        node.propose(b"alpha".to_vec());
        node.propose(b"beta".to_vec());
        assert_eq!(node.log_len(), 2);
    }

    let recovered =
        RaftNode::with_storage(0, peers(1), transport.clone(), storage.clone());
    assert_eq!(recovered.log_len(), 2, "log restored across restart");
    assert_eq!(recovered.commit_index(), 0, "commit_index is volatile, resets");
}

#[test]
fn file_storage_round_trips() {
    // Write to a temp path, read it back.
    let dir = std::env::temp_dir();
    let path = dir.join(format!("raft_test_state_{}.json", std::process::id()));
    let _ = std::fs::remove_file(&path); // clean slate

    let storage = FileStorage::new(&path);
    assert!(storage.load().unwrap().is_none(), "no file yet -> None");

    let state = PersistentState {
        current_term: 7,
        voted_for: Some(3),
        log: vec![LogEntry { term: 7, command: b"cmd".to_vec() }],
        ..Default::default()
    };
    storage.save(&state).unwrap();

    // Fresh handle, same path.
    let reloaded = FileStorage::new(&path).load().unwrap().unwrap();
    assert_eq!(reloaded, state, "file storage round-trips exactly");

    let _ = std::fs::remove_file(&path);
}
