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

Design guidance used for the dashboard (read 2026-12-02, D18):
- Anthropic public skills repository, `skills/frontend-design/SKILL.md` (Apache-2.0, licence file in the same folder). Principles taken: ground the design in the subject (a live cluster operator console), make deliberate type and palette choices instead of template defaults, spend boldness in one memorable element, use motion only where it explains something (leader change, commit, deadline extension), keep keyboard focus and reduced-motion support, write plain active-voice interface copy. Only the principles are used; the skill text is not copied into the repo.

To read and cite when used (add a line with date read and what we took from it):
- raft.github.io (visualisation and paper)
- "Students' Guide to Raft" (common implementation pitfalls)
