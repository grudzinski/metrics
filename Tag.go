package metrics

// Tag is a key and a value written on every line, set once in Conf.GlobalTags.
type Tag struct {
	Key   string
	Value string
}
