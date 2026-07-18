//! A runnable demo of the KV-on-Raft service.
//!
//!   cargo run -p kvraft --example demo
//!
//! Starts a 3-node in-process cluster, waits for a leader, then drives it with
//! a couple of clients doing puts, appends, and gets — printing the results.

use std::sync::Arc;
use std::time::{Duration, Instant};

use kvraft::server::KvServer;
use kvraft::Clerk;
use raft::runtime::ChannelNetwork;
use raft::storage::{MemoryStorage, Storage};

fn main() {
    let net = ChannelNetwork::new();
    let peers: Vec<u64> = (0..3).collect();
    let servers: Vec<Arc<KvServer>> = (0..3)
        .map(|id| {
            Arc::new(KvServer::start(
                id,
                peers.clone(),
                net.clone(),
                Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
                Duration::from_millis(150),
                Duration::from_millis(40),
            ))
        })
        .collect();

    // Wait for a leader.
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if servers.iter().any(|s| s.is_leader()) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let leader = servers.iter().position(|s| s.is_leader());
    println!("leader elected: node {leader:?}");

    let mut alice = Clerk::new(1, servers.clone());
    let mut bob = Clerk::new(2, servers.clone());

    alice.put("greeting", "hello");
    println!("alice put   greeting = hello");

    bob.append("greeting", ", world");
    println!("bob   append greeting += \", world\"");

    println!("alice get   greeting = {:?}", alice.get("greeting"));

    // A little interleaved append workload.
    alice.put("counter", "");
    for _ in 0..3 {
        alice.append("counter", "a");
        bob.append("counter", "b");
    }
    println!("counter after 3 a's + 3 b's = {:?}", alice.get("counter"));

    for s in servers {
        s.stop();
    }
    println!("done.");
}
