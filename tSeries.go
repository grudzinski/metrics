package metrics

import (
	"math"
	"sync"
	"sync/atomic"
)

type tSeries struct {
	values []string
	count  atomic.Int64
	sum    atomic.Int64
	min    atomic.Int64
	max    atomic.Int64
	last   atomic.Int64
}

var seriesPool sync.Pool

func releaseSeries(seriesOfMetrics []map[uint64]*tSeries) {
	for _, seriesByHash := range seriesOfMetrics {
		for _, series := range seriesByHash {
			seriesPool.Put(series)
		}
	}
}

// init keeps the values of keyValuePairs, the elements at odd indices.
func (s *tSeries) init(keyValuePairs []string) {
	values := s.values[:0]
	for i := 1; i < len(keyValuePairs); i += 2 {
		values = append(values, keyValuePairs[i])
	}
	s.values = values
	s.count.Store(0)
	s.sum.Store(0)
	s.min.Store(math.MaxInt64)
	s.max.Store(math.MinInt64)
	s.last.Store(0)
}

func (s *tSeries) storeMin(value int64) {
	for {
		current := s.min.Load()
		if value >= current {
			return
		}
		if s.min.CompareAndSwap(current, value) {
			return
		}
	}
}

func (s *tSeries) storeMax(value int64) {
	for {
		current := s.max.Load()
		if value <= current {
			return
		}
		if s.max.CompareAndSwap(current, value) {
			return
		}
	}
}

func (s *tSeries) add(value int64, aggregates Aggregate) {
	if aggregates&(Count|Avg) != 0 {
		s.count.Add(1)
	}
	if aggregates&(Sum|Avg) != 0 {
		s.sum.Add(value)
	}
	if aggregates&Min != 0 {
		s.storeMin(value)
	}
	if aggregates&Max != 0 {
		s.storeMax(value)
	}
	if aggregates&Last != 0 {
		s.last.Store(value)
	}
}

// appendFields writes each chosen aggregate followed by a comma; the caller turns the last comma
// into the space before the timestamp.
func (s *tSeries) appendFields(dst []byte, aggregates Aggregate) []byte {
	count := s.count.Load()
	sum := s.sum.Load()
	if aggregates&Count != 0 {
		dst = appendField(dst, "count", count)
	}
	if aggregates&Sum != 0 {
		dst = appendField(dst, "sum", sum)
	}
	if aggregates&Avg != 0 {
		avg := float64(sum) / float64(count)
		dst = appendFloatField(dst, "avg", avg)
	}
	if aggregates&Min != 0 {
		minValue := s.min.Load()
		dst = appendField(dst, "min", minValue)
	}
	if aggregates&Max != 0 {
		maxValue := s.max.Load()
		dst = appendField(dst, "max", maxValue)
	}
	if aggregates&Last != 0 {
		last := s.last.Load()
		dst = appendField(dst, "last", last)
	}
	return dst
}
