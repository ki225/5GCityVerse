# SQLite storage

`city/demands.py` stores editable revisions, frozen startup inputs, structured intents and their operation IDs. `city/residents.py` stores resident registration outcomes and bootstrap targets.

`scenario/queue.py` holds scenario submissions and pending work. `scenario/direct_rounds.py` saves each demand milestone, resource identity, receiver interval, decision and cleanup result. A compact summary feeds network health. `city/topology.py` stores topology samples.

Repositories initialize the current schema in the installation state directory. `core/connection.py` manages SQLite transactions and bounds competing round writers.

Receiver windows are archived per round and sequence. The current snapshot keeps the latest 200 intervals for live reads. Earlier observation pages read the same samples from SQLite.
