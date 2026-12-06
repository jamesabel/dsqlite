# dsqlite: design brief

Row-level last-write-wins sync of a local SQLite database through an S3 bucket, as a Python 
library on top of [msqlite](https://github.com/jamesabel/msqlite) and
[awsimple](https://github.com/jamesabel/awsimple). No service runs anywhere.

Write history is kept in each local database to enable state restoration for a given primary key. The bucket keeps
change objects only until a snapshot includes them and they are old enough that no peer still needs them.

# Scope

**What it is.** Each machine keeps an ordinary local SQLite file and uses it through
`msqlite.Database` exactly as today. Triggers record which rows changed. The library
uploads those rows to a bucket, downloads other machines' rows, and merges them. When two
machines change the same row, the newer write wins. Keeps a history of writes so that state 
can be restored.

**What it is not.**

- Not a distributed SQL database: no transactions across machines, no global constraints.
- Not a merge of concurrent edits inside one row (version 1 replaces whole rows).
- Not for sustained high write rates. SQLite serializes writers, and every push costs S3
  requests.
- Not a schema migration tool. For a given table there is exactly one schema globally. It is
  written in the bucket and available to all peers. If that schema changes, a peer must start
  over from scratch with the new global schema: it changes its tables, removes what dsqlite
  keeps in the local database (`start_over()`) and syncs again as a later schema version.
  The change is made in the bucket by an explicit call (`change_schema()`), never by a sync.
  dsqlite has no responsibility during a migration other than being able to start over.
  A schema change is the nuclear option, and it is up to the application to manage it: it
  should happen rarely, ideally never. When a schema changes, everything synced under the
  prior schema is useless, and everything associated with it is deleted.

**Assumed scale**: 2 to around 20 replicas (order of magnitude), databases up to a few GB, bursty
writes, and sync latency of around zero to 10 seconds (order of magnitude) with notifications.


# What an application can rely on

- **G1 Local first.** Reads and writes touch only the local file. They never wait for the
  network and they work offline.
- **G2 Convergence.** All instances of a database will eventually converge.
- **G3 Newest write wins.** For each row, the state with the greatest stamp survives.
  Stamps are totally ordered.
- **G5 Atomic application.** A pushed object never contains half of a local transaction,
  and a peer applies an object in one transaction. A row where the peer already holds
  something newer is the one exception.
- **G6 Crash safety.** A crash at any point loses no committed local change and never
  rewrites an object in the bucket.

# Distribution

This library will be distributed via PyPI.

Uses the MIT License.

# Example applications 

## Peer-to-peer file sync 

dsqlite can be used as the state management for a peer-to-peer file sync application that uses 
common cloud based blob storage - such as AWS S3 - as the peer-to-peer state communication mechanism.

Each file's row is keyed by a UUID v7 rather than by its path, with the path in an indexed (not unique) column, 
so that a file's history stays in one piece when it is renamed or moved; the application resolves the case of 
two machines creating the same path while out of sync.

## Distributed "todo" list

dsqlite can be used to create a "todo" list that can be accessed across multiple computers.
Written using PySide as a taskbar app, this application can have rows of "todo" items with columns 
such as title, description, assignee, created date, modified date, and finished date.
