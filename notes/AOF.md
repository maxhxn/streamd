# Issues to address while working with AOF
- CSV is not the best format, its simpler and faster to use the binary format whihc first encodes the string length and then raw string.

- after deletion you have to append a tombstone record that tells the compaction and segment merger to ignore the deleted key

- for indexing we maintain the hashmap {key, byte_offset}

- In situation of crash reloading the whole hashmap index and rebuilding the segment is long running process if files are large. To deal with it efficiently we store the snapshot of the hashmap index on the disk and reload it in-memory when server is up.

- crash can occurr anytime, to deal with the partially written records we can use checksums to ignore the corrupt records.

- we should only employ one writer thread as the AOF is appenf only and immutable duplicate writes can create problems.

# why append only file design turns out to be good?
- its faster than random write and read design
- concurrency and crash recovery are simpler
- merging of segments avoid fragmentation of segments over time.

# Sorted String Tables (SSTables)
the hashmap is sorted by the keys and every key appear only once, gives advantages over log segments with hashmap indexes

- merging becomes easier like just mergesort
- searching is faster
- we should do the merging and compaction on them to safe some query time.

we can use data structures like red black or AVL trees to maintain the sorted string tables.

## Algorithm for using SSTables:
- an incoming record stored in the in memory balanced tree.
- every write is recorded in the log file to recreate the tree in case fo crash.
- the records also permanently written on disk in form SSTables.
- it can be slow if key doesn't exists then it will be very in-efficient for such cas we can maintain bloom filters

# B-Tree
Unlike SSTables the B-tree data structure breaks the database into fixed size segments (4kb in size) this complements the disk as it also divides into fixed size variables.

Each page can be identified by address so each page is linked inot another.

We use WAL (Write ahead log) with b-trees to deal with the crashes.

There is also a efficient way instead of using WAL we use copy-on-write schema. Modified page is referred to new location and parents also moved to new location this is useful for concurrency control.

We can save space of pages by not storing whole keys but instead abbreviate them especially for the interior pages.