**This is an alpha update and may not be ready for production use. This software was prepared by the Digital History Association, in cooperation with the wider Arweave ecosystem.**

**Peer to peer communication:**

The performance and stability of peer to peer communication have improved. Special thanks to Olotu Olelalekan Oluwatosin for his help.

**Coordinated mining:**

Fixed a mining cache accounting bug in coordinated mining. A miner could see a constant stream of `mining_worker_failed_to_process_chunk1` errors with the reason `cache_limit_exceeded`, even with plenty of free memory. The node now reserves cache space for the recall ranges it reads on behalf of its peers.

Thanks to Discord user Qwinn for reporting the bug.

**New API:**

Added `GET /tx/{id}/ecdsa_owner` returning the Base64URL-encoded public key of an ECDSA transaction.

**Other highlights:**

- When the same data is uploaded in multiple transactions, the disk pool avoids redundant writes. This reduces unnecessary storage work and can reduce related `invalidating_bad_data_record` warnings.
- When joining the network, the node now compares the ECDSA settled set it downloads with what its other trusted peers report. If they disagree, the node keeps its stored set and stops with a console message.
- Added the `ecdsa_settled_checksum` metric, which shows whether nodes agree on the ECDSA settled set.
- Fixed an occasional crash in block pre-validation.
- A mining worker that restarts now gets its cache limits, VDF sessions and difficulty back and keeps mining its partition.
- Fixed a crash in pool mode when a solution arrived with no pending request. Thanks to GitHub user wq969453423 for providing the fix.
- Updated the validation of partial solutions in pool mode.
- Fixed a bug where a change of an HTTP server option on a running node (`network.server.http.active_n`, `idle_timeout`, `inactivity_timeout`, `linger_timeout`, `request_timeout` and `max_connections`) did not take effect.
- Block index lookups by height are faster now.
