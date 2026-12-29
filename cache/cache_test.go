package cache

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"github.com/Vignesh-Rajarajan/ring-buffer-cache/config"
	"github.com/stretchr/testify/assert"
	"strings"
	"testing"
	"time"
)

func TestWriteAndGetCache(t *testing.T) {
	t.Parallel()
	conf := config.NewConfig(16, 5*time.Second, 10, 256, 1)
	c, _ := NewCache(conf)

	value := []byte("hello")

	c.Set("key", value)
	cachedValue, err := c.Get("key")
	assert.NoError(t, err)
	assert.Equal(t, value, cachedValue)
}

func TestNotFound(t *testing.T) {
	t.Parallel()
	conf := config.NewConfig(16, 5*time.Second, 10, 256, 1)
	c, _ := NewCache(conf)

	_, err := c.Get("key")
	assert.EqualError(t, err, "key not found")
}

type mockClock struct {
	value int64
}

func (mc *mockClock) epoch() int64 {
	return mc.value
}

func (mc *mockClock) set(val int64) {
	mc.value = val
}

func TestKeyEvictionWithTTL(t *testing.T) {
	t.Parallel()
	cl := mockClock{value: 0}
	c, _ := newCache(config.NewConfig(1, time.Second, 10, 256, 1), &cl, hash)
	c.Set("key", []byte("value"))
	cl.set(6)
	c.Set("key1", []byte("value1"))
	_, err := c.Get("key")
	assert.EqualError(t, err, "key not found")
}

func TestKeyUpdate(t *testing.T) {
	t.Parallel()
	cl := mockClock{value: 0}
	c, _ := newCache(config.NewConfig(1, 6*time.Second, 1, 256, 1), &cl, hash)
	c.Set("key", []byte("value"))
	cl.set(5)
	c.Set("key", []byte("value1"))
	cl.set(7)
	c.Set("key2", []byte("value2"))
	val, err := c.Get("key")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value1"), val)
}

func hashStub(_ []byte) uint64 {
	return 5
}

func TestHashCollision(t *testing.T) {
	t.Parallel()
	conf := config.NewConfig(16, 5*time.Second, 10, 256, 1)
	c, _ := NewCache(conf)
	c.hash = hashStub

	c.Set("key", []byte("value"))
	val, err := c.Get("key")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value"), val)

	c.Set("test", []byte("value treu"))
	val, err = c.Get("test")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value treu"), val)

	val, err = c.Get("key")
	assert.EqualError(t, err, "collision detected : both key \"key\" entryKey \"test\" has same hash 5")
}

func TestEntryBiggerThanMaxCacheSize(t *testing.T) {
	t.Parallel()
	conf := config.NewConfig(1, 5*time.Second, 10, 256, 1)
	conf.HardMaxCacheSize = 1
	c, _ := NewCache(conf)
	c.hash = hashStub

	err := c.Set("key", blob('a', 1024*1025))
	assert.Error(t, err)
}

func TestOldestEntryRemoval(t *testing.T) {
	t.Parallel()
	conf := config.NewConfig(1, 10*time.Second, 1, 1, 1)
	c, _ := NewCache(conf)

	assert.NoError(t, c.Set("key1", blob('a', 1024*400)))
	assert.NoError(t, c.Set("key2", blob('b', 1024*400)))
	assert.NoError(t, c.Set("key3", blob('c', 1024*800)))

	_, err := c.Get("key1")
	assert.EqualError(t, err, "key not found")
	_, err = c.Get("key2")
	assert.EqualError(t, err, "key not found")
	val, err := c.Get("key3")
	assert.NoError(t, err)
	assert.Equal(t, blob('c', 1024*800), val)
}

func TestHardMaxCacheSizeIsInMegabytes(t *testing.T) {
	t.Parallel()
	c, _ := NewCache(config.NewConfig(1, 5*time.Second, 10, 256, 1))

	assert.NoError(t, c.Set("key", blob('a', 1024*400)))
	val, err := c.Get("key")
	assert.NoError(t, err)
	assert.Equal(t, blob('a', 1024*400), val)
}

func TestHardMaxCacheSizeSmallerThanShardCount(t *testing.T) {
	t.Parallel()
	c, _ := NewCache(config.NewConfig(16, 5*time.Second, 10, 256, 1))

	// 1 MB over 16 shards is 64 KB per shard, not unlimited
	assert.Error(t, c.Set("key", blob('a', 1024*65)))
	assert.NoError(t, c.Set("key", blob('a', 1024*60)))
}

func TestOversizedSetKeepsExistingEntries(t *testing.T) {
	t.Parallel()
	c, _ := NewCache(config.NewConfig(1, 5*time.Second, 10, 64, 1))
	assert.NoError(t, c.Set("key", []byte("old")))
	assert.NoError(t, c.Set("other", []byte("value")))

	assert.Error(t, c.Set("key", blob('x', 1024*1025)))

	val, err := c.Get("key")
	assert.NoError(t, err)
	assert.Equal(t, []byte("old"), val)
	val, err = c.Get("other")
	assert.NoError(t, err)
	assert.Equal(t, []byte("value"), val)
	assert.Equal(t, 2, c.shards[0].Entries.Size())
}

func TestOnRemoveCallBack(t *testing.T) {
	t.Parallel()
	conf := config.NewConfig(1, time.Second, 1, 256, 1)
	onRemoveInvoked := false
	conf.OnRemoveCallback = func(key string, value []byte) {
		onRemoveInvoked = true
		assert.Equal(t, "key", key)
		assert.Equal(t, []byte("value"), value)
	}

	c, _ := NewCache(conf)
	clock := &mockClock{value: 0}
	c.clock = clock

	c.Set("key", []byte("value"))
	clock.set(5)
	c.Set("key2", []byte("value2"))
	assert.True(t, onRemoveInvoked)
}

// wrappedGrowth fills a 140 byte shard until it wraps, then forces it to grow.
// It is the same sequence as the animation in the readme.
func wrappedGrowth(t *testing.T, lastKey string) (*Cache, *mockClock, *[]string) {
	removed := &[]string{}
	conf := config.NewConfig(1, 10*time.Second, 10, 14, 1)
	conf.OnRemoveCallback = func(key string, _ []byte) { *removed = append(*removed, key) }
	cl := &mockClock{}
	c, err := newCache(conf, cl, hash)
	assert.NoError(t, err)

	assert.NoError(t, c.Set("a", blob('a', 70)))
	cl.set(5)
	assert.NoError(t, c.Set("b", blob('b', 10)))
	cl.set(12)
	assert.NoError(t, c.Set("c", blob('c', 10)))
	assert.NoError(t, c.Set(lastKey, blob('d', 30)))
	return c, cl, removed
}

func offset(c *Cache, key string) int {
	return int(c.shards[0].Buckets[hash([]byte(key))])
}

func assertValue(t *testing.T, c *Cache, key string, want []byte) {
	t.Helper()
	got, err := c.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestGetAfterWrappedGrowth(t *testing.T) {
	t.Parallel()
	c, _, removed := wrappedGrowth(t, "d")

	assert.Equal(t, []int{1, 34, 67}, []int{offset(c, "b"), offset(c, "c"), offset(c, "d")})
	assertValue(t, c, "b", blob('b', 10))
	assertValue(t, c, "c", blob('c', 10))
	assertValue(t, c, "d", blob('d', 30))
	assert.Equal(t, 3, c.shards[0].Entries.Size())
	assert.Equal(t, 3, c.shards[0].Len())
	assert.Equal(t, []string{"a"}, *removed)
}

func TestOverwriteDuringWrappedGrowth(t *testing.T) {
	t.Parallel()
	c, cl, _ := wrappedGrowth(t, "b")

	assert.Equal(t, []int{67, 34}, []int{offset(c, "b"), offset(c, "c")})
	assert.Equal(t, 3, c.shards[0].Entries.Size())
	assert.Equal(t, 2, c.shards[0].Len())
	assertValue(t, c, "b", blob('d', 30))

	cl.set(16) // the superseded b is now the oldest entry and has expired
	assert.NoError(t, c.Set("e", []byte("e")))
	assertValue(t, c, "b", blob('d', 30))
}

func TestRepeatedWrappedGrowthKeepsEveryKey(t *testing.T) {
	t.Parallel()
	model := map[string][]byte{}
	conf := config.NewConfig(1, time.Second, 10, 14, 1)
	conf.OnRemoveCallback = func(key string, value []byte) {
		if bytes.Equal(model[key], value) {
			delete(model, key)
		}
	}
	cl := &mockClock{}
	c, err := newCache(conf, cl, hash)
	assert.NoError(t, err)

	relocations := 0
	relocate := c.shards[0].Entries.OnRelocate
	c.shards[0].Entries.OnRelocate = func(newPos func(int) int) {
		relocations++
		relocate(newPos)
	}

	for i := 0; i < 3000; i++ {
		cl.set(int64(i / 20))
		key := fmt.Sprintf("key-%d", i%13)
		value := blob('v', 10+i/4)
		binary.BigEndian.PutUint32(value, uint32(i))
		if err := c.Set(key, value); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		model[key] = value

		for k, want := range model {
			got, err := c.Get(k)
			if err != nil || !bytes.Equal(want, got) {
				t.Fatalf("step %d: wrong value for %s: %v", i, k, err)
			}
		}
		if len(model) != c.shards[0].Len() {
			t.Fatalf("step %d: %d keys, want %d", i, c.shards[0].Len(), len(model))
		}
	}
	assert.GreaterOrEqual(t, relocations, 3)
}

// within fails the test instead of hanging it when fn deadlocks
func within(t *testing.T, d time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatal("timed out")
	}
}

// filled returns a cache holding more keys than the Keys channel can buffer
func filled(t *testing.T, shards, keys int) *Cache {
	c, err := NewCache(config.NewConfig(shards, time.Minute, 10, 64, 0))
	assert.NoError(t, err)
	for i := 0; i < keys; i++ {
		assert.NoError(t, c.Set(fmt.Sprintf("key-%d", i), []byte("v")))
	}
	return c
}

func TestKeysReturnsEveryKeyAndCloses(t *testing.T) {
	t.Parallel()
	c := filled(t, 4, 3000)
	seen := map[string]bool{}
	within(t, 5*time.Second, func() {
		for info := range c.Keys() {
			seen[info.Key] = true
		}
	})
	assert.Len(t, seen, 3000)
}

func TestSetWhileRangingOverKeys(t *testing.T) {
	t.Parallel()
	c := filled(t, 1, 3000)
	count := 0
	within(t, 5*time.Second, func() {
		for info := range c.Keys() {
			assert.NoError(t, c.Set(info.Key, []byte("new")))
			count++
		}
	})
	assert.Equal(t, 3000, count)
}

func TestAbandonedKeysDoesNotBlockWrites(t *testing.T) {
	t.Parallel()
	c := filled(t, 1, 3000)
	<-c.Keys()
	within(t, 5*time.Second, func() {
		assert.NoError(t, c.Set("another", []byte("v")))
	})
}

func TestKeyLengthLimit(t *testing.T) {
	t.Parallel()
	c, _ := NewCache(config.NewConfig(1, time.Minute, 10, 64, 0))

	for _, length := range []int{65517, 65518, 65535} {
		key := strings.Repeat("k", length)
		assert.NoError(t, c.Set(key, []byte("value")))
		assertValue(t, c, key, []byte("value"))
	}

	key := strings.Repeat("k", 65536)
	assert.Error(t, c.Set(key, []byte("value")))
	_, err := c.Get(key)
	assert.Error(t, err)
}

func blob(b byte, length int) []byte {
	buff := make([]byte, length)
	for idx := range buff {
		buff[idx] = b
	}
	return buff
}
