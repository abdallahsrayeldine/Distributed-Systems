# References

Used for understanding only. We write our own Raft and do not copy any existing implementation.
Entries marked (plan) come from the plan's reference list; others are added when actually read.

1. D. Ongaro and J. Ousterhout. *In search of an understandable consensus algorithm (extended version)*, 2014. (plan [1])
2. M. J. Fischer, N. A. Lynch and M. S. Paterson. Impossibility of distributed consensus with one faulty process. J. ACM 32(2), 1985. (plan [2])
3. L. Lamport. Time, clocks, and the ordering of events in a distributed system. CACM 21(7), 1978. (plan [3])
4. F. Cristian. Probabilistic clock synchronization. Distributed Computing 3(3), 1989. (plan [4])
5. M. van Steen and A. S. Tanenbaum. *Distributed Systems*, 4th ed., v4.03, 2025. (plan [5])
6. HashiCorp. Consul documentation: architecture, bootstrapping (`bootstrap_expect`) and DNS interface. (plan [6])
7. eBay. Help pages on automatic bidding and extended bidding. (plan [7])

Read 2026-12-11 for the improvement plan (D34-D36); only general ideas taken:
- D. Ongaro. *Consensus: Bridging Theory and Practice*, PhD thesis, Stanford, 2014: client sessions (6.3), ReadIndex and follower reads (6.4), single-server membership changes (4.1), pre-vote (9.6).
- D. Ongaro. "Bug in single-server membership changes", raft-dev mailing list, 10 July 2015 (read 2026-12-12 for the report): the counterexample reproduced in `tests/scenarios/raft/test_membership_change.py` and the fix we use (a leader changes membership only after an entry of its own term is committed): https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E
- eBay help, "Resolving unpaid items" (4 calendar days to pay, then cancel and second-chance offer): https://www.ebay.com/help/selling/getting-paid/resolving-unpaid-items?id=4137
- eBay official time and auction end times (For Dummies guide; eBay community posts, anecdotal): https://www.dummies.com/article/technology/notable-websites/ebay/for-seniors-how-to-synchronize-your-clock-with-an-ebay-auction-189655
- R. Shoup. Scalability best practices: lessons from eBay. InfoQ, 2008 (split by function and horizontally, no 2PC): https://www.infoq.com/articles/ebay-scalability-best-practices
- Data Center Knowledge, eBay's decentralised data centres (smaller sites near users to cut latency): https://www.datacenterknowledge.com/servers/ebay-designs-own-servers-decentralizes-data-center-strategy

Design guidance used for the dashboard (read 2026-12-02, D18):
- Anthropic public skills repository, `skills/frontend-design/SKILL.md` (Apache-2.0, licence file in the same folder). Principles taken: ground the design in the subject (a live cluster operator console), make deliberate type and palette choices instead of template defaults, spend boldness in one memorable element, use motion only where it explains something (leader change, commit, deadline extension), keep keyboard focus and reduced-motion support, write plain active-voice interface copy. Only the principles are used; the skill text is not copied into the repo.

To read and cite when used (add a line with date read and what we took from it):
- raft.github.io (visualisation and paper)
- "Students' Guide to Raft" (common implementation pitfalls)
