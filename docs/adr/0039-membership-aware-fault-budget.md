# ADR 0039: Membership-aware fault budgets and uncommitted repair sources

## Status

Accepted.

## Context

Week 6 adds membership changes, so the number of voters can shrink while a
run is in progress. The storage fault atlas still sized its hard-state
survivor budget from the original cluster: for three nodes it allowed one
permanent loss even after the committed configuration had two voters. A
two-voter configuration has no spare node, so that loss removed the last
possible majority. Seeds 8758, 23693, 28955, 41430, 51594, 73454, 75313 and
79931 stalled after heal with no electable quorum.

Repair also required every fetched entry to match the committed archive or
a peer commit. A corrupted uncommitted tail can be the only copy needed to
finish a joint transition: in seed 74312 the joint entry that would make the
repaired node a voter could not commit until that node rejoined, and the
node could not rejoin until the entry committed. Seed 20092 exposed the
other side: a leader crashed with an uncommitted suffix, and the only peer
holding the corrupt index was a follower, not the next leader.

A stale node is never deleted from the simulator while a committed config may
still name it. Selecting one config by term and log index would let that node
replace the active config in the atlas with its older, larger one.

## Decision

1. The atlas tracks the voter sets currently in force. The simulator
   publishes every normal voter set held by a live node and both sides of
   any joint transition observed on a live node. Keeping all of them makes
   a stale larger set a constraint rather than a replacement for the
   smaller active set. A permanent hard-state loss is allowed only when
   every configuration that names the node still has a majority of its
   voters after excluding the node and every node already known to have
   lost hard state. Before the first observation the fixed `N - Q` budget
   remains in force.
2. Repair may source an uncommitted entry only when a peer holds the same
   index and term as an entry this node previously acknowledged. At most
   one entry exists for an index and term, and Raft log matching makes its
   whole prefix identical, so the repaired log cannot become a fork. A peer
   that merely holds an uncommitted entry is not a source. Every committed
   index still passes `validate_repair_entry`, which requires archive
   agreement or a peer commit covering the index.
3. The liveness checks and the farm profiles are unchanged. Faults still
   fire wherever recovery remains possible; they are vetoed only where the
   active configuration has no majority left to recover with.

## Consequences

- A permanent loss is no longer injected when the current configuration
  cannot spare the node, including the two- and one-voter configurations
  that reconfiguration can produce.
- A joint transition can complete when the only missing entry is still
  uncommitted, and a crashed leader can recover its own acknowledged suffix
  from a follower.
- An implanted uncommitted entry is identical to the one this node already
  acknowledged. A new leader may still overwrite it; no committed entry is
  replaced.
- The guarantee covers confirmed permanent losses. A hard-state sector torn
  while the configuration still had a spare is not tracked as latent damage;
  a later shrink can expose it. That gap is an open item in the Week 6
  report.
- The atlas is refreshed once per tick and immediately on a config proposal.
  Each refresh allocates small voter sets and discards them when unchanged.
