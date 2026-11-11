- ##### fsync():
    the data first saved in-memory cache by OS before writing it to disk, using POSIX fsync() blocks the execution until the disk acknowledges that data is saved or not.

- using AOF is beneficial for persistence you can use fsync() policies: like every second, every query or no fsync at all.

- AOF can be slower with exact fsync() or everysec fsync().

- ##### Snapshotting:
    It is one of the way for persistence, usine CoW (copy-on-write) scheme.
    - the child process forked.
    - write the data from log file or temp file to a new file.
    - the new file replaces the old one.

- But still Snapshotting is not durable a crash or stopping of server can result in loss of data.

- A better approach would be Append-Only-File (AOF).
    - appendfsync always: very very slow, but safe.
    - appendfsync everysec: fast enough, sometimes as fast as snapshotting.
    - appendfsync no: data in hands of OS, no safety, fastest.