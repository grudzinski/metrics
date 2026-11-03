package metrics

import (
	"fmt"
	"slices"
	"sync"
)

// Metric is a measurement declared once by Metrics.Metric, with the aggregates it keeps and its tag
// keys in order. Each distinct list of tag values is a series of its own.
type Metric struct {
	name       string
	aggregates Aggregate
	keys       []string
	lock       sync.RWMutex
	series     map[uint64]*tSeries
}

func (m *Metric) init(name string, aggregates Aggregate, keys []string) {
	m.name = name
	m.aggregates = aggregates
	m.keys = keys
	m.series = make(map[uint64]*tSeries)
}

// panicOnKeyValuePairs formats a copy of keyValuePairs, so that the caller's variadic slice does not
// escape and Add stays free of allocations.
func panicOnKeyValuePairs(name string, keys, keyValuePairs []string) {
	pairs := slices.Clone(keyValuePairs)
	msg := fmt.Sprintf("metrics: %s takes keys %q in this order, got %q", name, keys, pairs)
	panic(msg)
}

func (m *Metric) addToNewSeries(hash uint64, value int64, keyValuePairs []string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	series, ok := m.series[hash]
	if !ok {
		series, ok = seriesPool.Get().(*tSeries)
		if !ok {
			series = new(tSeries)
		}
		series.init(keyValuePairs)
		m.series[hash] = series
	}
	series.add(value, m.aggregates)
}

// Add adds value to the series named by keyValuePairs: each declared key followed by its value,
// in the declared order, as in Add(1, "algorithm", "scrypt", "region", "eu-1"). A wrong, missing,
// extra or reordered key, or an odd count, panics. An empty value omits its tag from the line,
// and a newline in a value is written as "_".
//
// Add on an existing series allocates nothing and takes only a read lock.
func (m *Metric) Add(value int64, keyValuePairs ...string) {
	const fnv64offset = 14695981039346656037
	keys := m.keys
	if len(keyValuePairs) != 2*len(keys) {
		panicOnKeyValuePairs(m.name, keys, keyValuePairs)
	}
	hash := uint64(fnv64offset)
	for i, key := range keys {
		pair := keyValuePairs[2*i : 2*i+2]
		if pair[0] != key {
			panicOnKeyValuePairs(m.name, keys, keyValuePairs)
		}
		hash = hashString(hash, pair[1])
	}
	m.lock.RLock()
	series, ok := m.series[hash]
	if ok {
		series.add(value, m.aggregates)
		m.lock.RUnlock()
		return
	}
	m.lock.RUnlock()
	m.addToNewSeries(hash, value, keyValuePairs)
}

// swapSeries hands the series collected so far to the flush and starts an empty map; it waits for
// the Adds in flight, so no Add touches the returned series afterwards.
func (m *Metric) swapSeries() map[uint64]*tSeries {
	m.lock.RLock()
	size := len(m.series)
	m.lock.RUnlock()
	next := make(map[uint64]*tSeries, size)
	m.lock.Lock()
	defer m.lock.Unlock()
	series := m.series
	m.series = next
	return series
}

func (m *Metric) appendLine(dst []byte, globalTags []Tag, series *tSeries, timestamp []byte) []byte {
	dst = appendEscaped(dst, m.name, measurementSpecial)
	for i := range globalTags {
		tag := &globalTags[i]
		dst = appendTag(dst, tag.Key, tag.Value)
	}
	for i, key := range m.keys {
		dst = appendTag(dst, key, series.values[i])
	}
	dst = append(dst, ' ')
	dst = series.appendFields(dst, m.aggregates)
	dst[len(dst)-1] = ' '
	dst = append(dst, timestamp...)
	dst = append(dst, '\n')
	return dst
}
