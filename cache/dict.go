package cache

import (
	"hash/fnv"
	"sync"
	"time"

	"github.com/sardor-innatov/im_cacher_light/aof"
	"github.com/sardor-innatov/im_cacher_light/options"
	"github.com/sardor-innatov/im_cacher_light/protocol/resp"
)

type dictEntry struct {
	Key            string
	Value          resp.Value
	ExpiresAt      int64
	LastAccessedAt int64
	Next           *dictEntry
}

type Dict struct {
	buckets    []*dictEntry
	size       uint32
	sizeMask   uint32
	maxEntries int
	currentLen int
	mu         sync.RWMutex
	aof        *aof.AOF
}

func NewDict(opts options.Options) *Dict {

	aofObj, err := aof.OpenAOF(opts.AOFpath)
	if err != nil {
		panic(err.Error())
	}

	dict := &Dict{
		buckets:    make([]*dictEntry, opts.InitialSize),
		size:       opts.InitialSize,
		sizeMask:   opts.InitialSize - 1,
		mu:         sync.RWMutex{},
		maxEntries: opts.MaxKeysAmount,
		aof:        aofObj,
	}

	dict.aof.Scan(dict.Iterator)

	go dict.StartEvictionLoop(time.Second * time.Duration(opts.EvictionLoopInterval))

	return dict
}

func (d *Dict) calculateBucketIndex(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	hashValue := h.Sum32()

	return hashValue & d.sizeMask
}

func (d *Dict) Set(key string, value resp.Value, ttl int) {
	index := d.calculateBucketIndex(key)

	var expiresAt int64 = 0
	if ttl > 0 {
		expiresAt = time.Now().Add(time.Second * time.Duration(ttl)).UnixNano()
	}

	current := d.buckets[index]
	for current != nil {
		if current.Key == key {
			// if u want to set value without restarting ttl -> TTL = -1
			// for example : for rate limiting you need to increase counter of requests
			// and the expire date must remain
			// in such cases ttl must be -1
			if ttl == -1 {
				d.mu.Lock()
				current.Value = value
				current.LastAccessedAt = time.Now().UnixNano()
				d.mu.Unlock()
				return
			}
			d.mu.Lock()
			current.Value = value
			current.ExpiresAt = expiresAt
			current.LastAccessedAt = time.Now().UnixNano()
			d.mu.Unlock()
			return
		}
		current = current.Next
	}

	for d.currentLen >= d.maxEntries {
		d.evictApproximatedLRU()
	}

	newEntry := &dictEntry{
		Key:            key,
		Value:          value,
		ExpiresAt:      expiresAt,
		LastAccessedAt: time.Now().UnixNano(),
	}

	d.mu.Lock()
	newEntry.Next = d.buckets[index]
	d.buckets[index] = newEntry
	d.currentLen++
	d.mu.Unlock()
}

func (d *Dict) Get(key string) (*resp.Value, bool) {
	index := d.calculateBucketIndex(key)

	dictElem := d.buckets[index]
	for dictElem != nil {
		if dictElem.Key == key {
			if dictElem.ExpiresAt < time.Now().UnixNano() {
				return nil, false
			}
			dictElem.LastAccessedAt = time.Now().UnixNano()
			return &dictElem.Value, true
		}

		dictElem = dictElem.Next
	}

	return nil, false
}

func (d *Dict) Del(key string) {
	index := d.calculateBucketIndex(key)

	dictElem := d.buckets[index]
	var preElem *dictEntry
	for dictElem != nil {
		if dictElem.Key == key {
			if preElem == nil {
				d.mu.Lock()
				d.currentLen--
				d.buckets[index] = dictElem.Next
				d.mu.Unlock()
				return
			}
			d.mu.Lock()
			d.currentLen--
			preElem.Next = dictElem.Next
			d.mu.Unlock()
			return
		}

		preElem = dictElem
		dictElem = dictElem.Next
	}
}
