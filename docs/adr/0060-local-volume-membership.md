# ADR 0060 — Local volume membership

Bog can serve one history with two local directories. On first expansion,
stop Bog and supply the original directory as `-data-dir` and an empty
directory as `-additional-data-dir`. Use both flags in the same roles on
subsequent starts. The added directory becomes the sole ingest destination.
The original directory retains its committed rows and its append boundary
stays fixed. Both directories must use trusted service-owned local storage
with directory locking, atomic rename, and file and directory sync.

## Durable registration

The command takes the regular WAL owner lock on each directory inode before
reading membership, checking emptiness, or recovering storage. The locks
also exclude stopped operations. The versioned `bog.volume-membership`
record in each member identifies its role, both canonical absolute paths,
their filesystem IDs and directory inode numbers, and the first unused
ordinal on the original member. Recovery checks each pinned inode against
its recorded member and validates the original WAL's ordinal boundary.
A lone member, a missing member, an unexpected path or inode, or conflicting
records prevents listener startup.

The original directory is recovered and the additional directory's parent
is synced before first registration. The command then completes these steps
under both locks.

1. Install a pending record on the original directory.
2. Install the additional directory's complete record.
3. Mark the original directory complete.

Each installation syncs the staged file, renames it over the record, and
syncs the pinned directory. If the original filesystem cannot allocate
data blocks but can still create directory entries, Bog can stage the
original record as a directory of empty files whose names encode the
record. It syncs the entries and staging directory before renaming. A
rename of the existing pending record can mark the original complete
without allocating another copy. The additional WAL can initialize after
both records are complete. A repeat invocation with the same directories can
resume at any of the three steps. A stage on its own on the original member
can be cleared when retrying with an empty additional directory. A pending
record permits finishing the named, identity-matched additional directory
when it is still empty or contains only a partial membership stage. A
complete original record requires the matching additional record, even if
the expected additional inode is empty. A record or stage fences
single-directory operation. Keep membership files with their WALs and use
a version that enforces membership to open either volume.

## Serving and recovery

Each WAL and checkpoint retains its local ordinal format. At query time the
command adds the recorded original boundary to additional-volume ordinals.
Raw pages, event scans, and timeline views order rows by timestamp and
this combined append ordinal. Each paired view owns the selected generation
and committed WAL suffix of each member, shares one query work meter, and
is charged for its pins and scan scratch. Retiring a cursor or draining the
issuing API releases both views.

The active owner handles HTTP and follower writes and drives readiness and
filesystem availability. A follower starts from its additional-directory
checkpoint when present and inherits the original checkpoint otherwise.
The live tail follows active commits. The original owner's recovery and
pin maintenance run independently of active ingest. First expansion
recovers the original raw authority before registration. Once the pair is
durable, Bog rebuilds missing or stale historical sidecars and the
historical WAL postings on the additional filesystem. Interrupted cache
work can resume under the registered pair. Both directory locks remain
held through storage drain.

## Backup and upgrade boundary

Until Bog can represent one recovery point covering both members, live
backup, stopped export, and upgrade verification refuse multi-volume
storage through a command-local typed error. Live backup refuses in the
execution callback after normal HTTP request validation and before taking
a backup capture. Stopped export and upgrade verification check membership
under the directory owner lock before walking rows, reading a reference,
writing output, or opening a listener. The gate applies to an explicit
two-directory invocation and to either registered member supplied alone.
