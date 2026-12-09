Locking Using Topology Servers
=====================

This doc describes the working of shard locking that Vitess does using the topo servers.

There are 2 variants of shard locking, `LockShard` which is a blocking call, and `TryLockShard` which tries to be a non-blocking call, but does not guarantee it.

`TryLockShard` tries to find out if the shard is available to be locked or not. If it finds that the shard is locked, it returns with an error. However, there is still a race when the shard is not locked, that can cause `TryLockShard` to still block.

### Working of LockShard

`getLockTimeout` gets the amount of time we have to acquire a shard lock. It is not the amount of time that we acquire the shard lock for. It is currently misadvertised. `LockShard` returns a context, but that context doesn't have a timeout on it. When the shard lock expires, the context doesn't expire, because it doesn't have a timeout. To check whether the shard is locked or not, we have `CheckShardLocked`.

The implementations of `LockShard` and `CheckShardLocked` differ slightly for all the different topology servers. We'll look at each of them separately.

### Etcd

In the Etcd implementation, a lock is a key attached to a lease, and etcd deletes the key when the lease expires or is revoked. The lock asks etcd for a lease whose TTL is `--topo-etcd-lease-ttl` (30 seconds by default), or 24 hours for a named lock. `LockWithTTL` asks instead for the TTL given with `topo.WithTTL`, rounded down to whole seconds. etcd may grant a longer TTL than requested.

Locks taken with `Lock`, `TryLock` or `LockWithTTL`, such as shard and keyspace locks, renew their lease with the `KeepAlive` API. This `KeepAlive` does not run on the context for acquiring the lock, so it continues after that context ends. If the etcd client ends the `KeepAlive`, as it may during an etcd outage, the lock retries renewing the same lease with `KeepAliveOnce`, and starts a new `KeepAlive` once a renewal succeeds. Renewal stops when the lock is unlocked, when the topo client is closed, or when etcd reports that the lease does not exist. In that last case the process logs `lease of the lock expired before the lock was released`. The lock never takes a new lease. See `keepAlive` in `go/vt/topo/etcd2topo/lock.go`.

Unlocking stops the renewal and asks etcd to revoke the lease. If the revoke returns an error, the key may remain until its lease expires. A lock whose lease is no longer renewed, for example because the process holding it died, is released when etcd expires the lease. This guards against servers crashing while holding the lock.

The Check function of etcd renews the lease once with `KeepAliveOnce`, and fails if that renewal fails.

Named locks (`LockName`) and leader election run their `KeepAlive` on the context they are taken with, and nothing starts a new one once it ends. `topo.Server` ends a named lock's context once the lock is acquired, so after that only `Check` renews a named lock's lease.


### ZooKeeper

In ZooKeeper, locks are implemented by creating ephemeral files. The ephemeral files are present until the connection is alive. So there doesn't look like a timeout on the shard lock, unless the connection/process dies.

The Check function doesn't do anything in ZooKeeper. The implementation just returns nil. To implement the Check functionality, we just need to check that the connection isn't broken and the ephemeral node exists.

### Consul

In Consul, the timeout for the lock is controlled by the `--topo-consul-lock-session-ttl` flag. 

The Check function works properly and checks if the lock still exists.