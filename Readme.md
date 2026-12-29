# Ring Cache: a key-value store with a ring buffer

An in-memory key-value cache written in Go for educational purposes. Keys are spread over shards, and each shard stores its entries as raw bytes in a ring buffer, with a map from key hash to offset.

![Animation: entries are appended to a ring buffer, an expired one is evicted, the tail wraps to the front, and the buffer doubles while keeping the oldest entry first](assets/ring-buffer.svg)

The animation follows one shard: append `a` and `b`, evict the expired `a`, wrap `c` to the front, then grow to fit `d`.

## Usage

```bash
go get github.com/Vignesh-Rajarajan/ring-buffer-cache
```

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/Vignesh-Rajarajan/ring-buffer-cache/cache"
	"github.com/Vignesh-Rajarajan/ring-buffer-cache/config"
)

func main() {
	// 16 shards, 10 minute TTL, initial room for 1000 entries of 256 bytes, 64 MB limit
	conf := config.NewConfig(16, 10*time.Minute, 1000, 256, 64)

	c, err := cache.NewCache(conf)
	if err != nil {
		log.Fatal(err)
	}

	if err := c.Set("greeting", []byte("hello")); err != nil {
		log.Fatal(err)
	}

	value, err := c.Get("greeting")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(value))
}
```

## Configuration

| Setting | Meaning |
|---|---|
| `Shards` | Number of independently locked shards. Must be a power of two, at least 1. |
| `TTL` | How long an entry lives, in whole seconds. |
| `MaxEntriesWindow`, `MaxEntrySize` | Only size the initial buffer: `max(window / shards, 10) * MaxEntrySize` bytes per shard, capped at the limit. Larger entries are still accepted. |
| `HardMaxCacheSize` | Total buffer limit in MB, split evenly between shards. `0` means unlimited, and buffers then start empty. The limit covers the buffers, not the maps or temporary copies made while growing. |
| `OnRemoveCallback` | Optional `func(key string, value []byte)` called when an entry leaves the buffer. Set it on the config before `NewCache`. |

## How it works

A lookup goes: key → FNV-1a hash → shard (`hash % shards`) → offset in that shard's map → bytes in the ring buffer.

### Entry layout

| Field | Size | Encoding |
|---|---|---|
| Entry length | 4 B | little-endian |
| Timestamp (seconds) | 8 B | big-endian |
| Key hash | 8 B | big-endian |
| Key length | 2 B | big-endian |
| Key | variable | |
| Value | variable | |

So each entry costs 22 bytes plus its key and value. Offset 0 of the buffer is never used, because the map returns 0 for a missing key.

### `Set`

1. Reject the entry if it could never fit within the shard's limit. Nothing is changed.
2. If the key already exists, mark the old copy as superseded. Its bytes stay until they reach the head.
3. Check the oldest entry, and evict it if its TTL has passed.
4. Append at `tail`. If there is no room at the end, wrap to the front.
5. If there is no room there either, allocate a bigger buffer.
6. If the shard is at its limit, evict the oldest entry and try again.

### Head, tail and growth

- `head` is the oldest entry and `tail` is where the next one goes.
- After a wrap, `rightMargin` marks where the older data ends.
- A wrapped buffer always keeps 36 bytes free between `tail` and `head`, so the two never meet.
- Growing a wrapped buffer copies the older entries first and the newer ones after them, which keeps them in first-in, first-out order. The shard then updates the offsets in its map.

## Known limitations

- `Get` returns expired entries until they are evicted. Each `Set` only checks the oldest entry of its own shard.
- `Keys()` copies the keys of each shard before sending them, so it costs memory in proportion to the number of keys. If you stop reading before the channel closes, its goroutines stay blocked and are never freed. It can include expired entries.
- `Cache.Reset()` does nothing.
- There is no `Delete`.
- Keys can be at most 65,535 bytes. `Set` returns an error for longer ones.
- `Shards: 0` panics with a division by zero.
- `OnRemoveCallback` runs while the shard is locked, so calling the cache from it can deadlock. It also fires for superseded values.
- Two keys with the same hash replace each other. `Get` on the replaced key returns a collision error.
- Offsets are 32-bit, so one shard must stay below 4 GB.

## Development

```bash
go test -race ./...
go test -bench . ./cache
```

| Package | Contents |
|---|---|
| `cache` | Public API: `Set`, `Get`, `Keys` |
| `shard` | One shard: the ring buffer, its index and lock |
| `circular_queue` | The byte ring buffer |
| `encoding` | Entry serialisation |
| `config` | Settings and sizing |
