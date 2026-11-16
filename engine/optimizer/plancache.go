package optimizer

import (
	"sync"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
)

var (
	planCache = newPlanCache()
)

type PlanCache struct {
	mutex sync.Mutex

	capacity int

	items map[string]*PlanCacheItem
	head  *PlanCacheItem
	tail  *PlanCacheItem
}

type PlanCacheItem struct {
	Key  string
	Plan *plan.PlanNode

	Flags       Flags
	Params      []any
	Tables      map[string]string
	TableSizes  map[string]int64
	StatsMTimes map[string]int64
	// LinkFilters maps each filtered link-formula to its generated predicate text.
	LinkFilters map[string]string

	prev *PlanCacheItem
	next *PlanCacheItem
}

func newPlanCache() *PlanCache {
	var cache PlanCache
	cache.capacity = 100
	cache.items = make(map[string]*PlanCacheItem)
	cache.head = new(PlanCacheItem)
	cache.tail = new(PlanCacheItem)
	cache.head.next = cache.tail
	cache.tail.prev = cache.head
	return &cache
}

func (cache *PlanCache) Get(key string) (PlanCacheItem, bool) {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()

	item, ok := cache.items[key]
	if !ok {
		return PlanCacheItem{}, false
	}

	cache.delListNode(item)
	cache.addListNode(item)

	return *item, true
}

func (cache *PlanCache) Set(arg PlanCacheItem) {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()

	old, ok := cache.items[arg.Key]
	if ok {
		cache.delListNode(old)
	}
	item := &arg
	cache.items[item.Key] = item
	cache.addListNode(item)

	for len(cache.items) > cache.capacity {
		item = cache.tail.prev
		delete(cache.items, item.Key)
		cache.delListNode(item)
	}
}

func (cache *PlanCache) addListNode(item *PlanCacheItem) {
	item.prev, item.next = cache.head, cache.head.next
	cache.head.next, cache.head.next.prev = item, item
}

func (cache *PlanCache) delListNode(item *PlanCacheItem) {
	item.prev.next, item.next.prev = item.next, item.prev
	item.prev, item.next = nil, nil
}
