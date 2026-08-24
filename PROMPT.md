# Build: a Kademlia DHT that survives churn, verified by adversarial simulation

Implement a Kademlia-style distributed hash table: k-buckets, iterative lookup, storage with republishing/expiry, and NAT-aware bootstrapping — then subject it to a deterministic simulator with realistic churn (nodes joining/leaving continuously) and prove lookup success rate and correctness under it.

## Why brutal
- Kademlia's XOR-metric routing table is easy to implement wrong in ways that still mostly work in a stable network and quietly fail under churn: stale k-bucket entries that never get replaced, incorrect bucket splitting near your own ID, and lookup termination conditions that stop too early and miss the actual closest nodes.
- Churn is the real test. A DHT that works perfectly with 1,000 static nodes and fails at 30%/hour churn is not a working DHT — you need a simulator that can run thousands of simulated hours in real seconds, with controllable churn rate and correlated departures (not just independent random ones).
- Value republishing and expiry under churn is a genuine tradeoff (too aggressive wastes bandwidth, too lazy loses data) and needs a defended policy plus a measurement of data availability over time as nodes leave.
- Eclipse and Sybil-adjacent attacks are real Kademlia weaknesses; you don't have to fully solve them, but you must characterize how many colluding nodes it takes to eclipse a target, measured in your simulator.

## Requirements
1. Full Kademlia: XOR distance, k-buckets with proper replacement policy (least-recently-seen eviction with liveness ping), iterative FIND_NODE/FIND_VALUE with alpha-parallelism, STORE with TTL and periodic republish.
2. A deterministic discrete-event network simulator: controllable latency distribution, packet loss, and churn (join/leave rate, session-length distribution reflecting real P2P measurements).
3. Bootstrapping from a small seed set into a full routing table, measured for convergence time.
4. Data availability under churn: for stored key-value pairs, measure retrieval success rate over simulated time as republishing and node churn interact.
5. Lookup correctness: verify iterative lookups actually converge to the true k closest nodes (checkable in the simulator, where you know ground truth).
6. Eclipse attack characterization: measure, as a function of adversarial node count and placement strategy, the probability of successfully eclipsing a target's view of the network.
7. NAT/connectivity awareness: some fraction of simulated nodes cannot receive unsolicited connections; the network must still function, and you must state how.

## Harness and tests
- **Churn survival, the centerpiece:** run the simulator at multiple churn rates (5%, 20%, 50% of nodes replaced per simulated hour) for a long simulated duration with continuous background stores and lookups, and report lookup success rate and stored-value retrieval rate over time at each churn level. This is the number that matters; report it honestly even where it's bad.
- **Ground-truth lookup correctness:** since the simulator knows every node's true position, verify that iterative lookups actually return the true k nearest nodes (not just "a plausible-looking set") across thousands of random lookups.
- **Bootstrap convergence:** measure how many rounds/how much time a joining node needs before its routing table is well-formed, across a range of network sizes.
- **Eclipse attack simulation:** place N adversarial nodes strategically near a target ID and measure what fraction of the target's routing table and lookup results become adversarial-controlled, as a function of N.
- **Partition and heal:** split the simulated network, run independently, then heal the partition; measure time to re-convergence and any data loss during the split.
- **Scale:** simulate at least 100,000 nodes; report routing table size, lookup hop count distribution, and message overhead per node.

## Deliverable
A complete, buildable implementation plus the verification harness as a runnable CLI. Use git and commit incrementally so progress is inspectable. Write a README stating: the architecture and why you chose it, the invariants you rely on, your measured results against ground truth or the reference implementation, and an explicit limits section — what this cannot do, and why. Any number in the README you did not actually measure must be labeled unmeasured. Never report a metric you did not compute.

Scope note: this is a multi-day-sized problem for a human team. Do not deliver a sketch, a skeleton, a subset, or a "production-ready foundation". Build the real thing, run the harness, fix what it finds, and iterate until the numbers are genuinely good.

DO NOT ASK ME ANY QUESTIONS. MAKE ASSUMPTIONS. DO NOT STOP UNTIL YOU ARE CONVICTED OF THE PERFECTION OF YOUR WORK
