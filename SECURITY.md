# Security boundary

This is an offline-first recovery simulator. No application endpoint accepts a remote broker address, executes consumer resets or performs business transactions. The optional integration test controls only a disposable local Docker container. Access to Docker is privileged. Run it on a dedicated test host.

The service trusts the local operator environment, system clock and storage. Do not expose it directly on a network. Use encrypted disks and backups, private directories, separate signing custodians and an independent record of checkpoint freshness. A local administrator can change the SQLite file, clock or keys. An offline receipt is a historical statement and cannot establish current authority.

Use tenant-specific opaque IDs and keyed record fingerprints. Even pseudonyms can be linkable. The database stores complete submitted metadata, policy, participant identifiers, journal, receipts and audit records. The report includes effect names and may disclose relationships. Keep customer evidence out of public repositories. Agree retention and disposal before ingesting exports. The optional benchmark fetch and image pulls are separate from the service.

The planner requires truthful, complete, aligned exports. If an external write is uncertain, mark it unknown. If producer duplicates, log compaction, divergent partitioning, missing dependencies or transactional markers invalidate the dense window, withhold the handoff. The guard is an assumption about what the downstream system will actually do. Neither two matching digests nor a signed assertion proves that a real source has stopped producing.

Report sensitive defects through a private maintainer channel. Do not include customer records, access material or private infrastructure details in public issues.
