package engine

import "path"

func matchAny(patterns []string, values ...string) bool {
	if len(patterns) == 0 {
		return false
	}
	for _, v := range values {
		if v == "" {
			continue
		}
		for _, p := range patterns {
			if p == "" {
				continue
			}
			matched, err := path.Match(p, v)
			if err != nil {
				if p == v {
					return true
				}
				continue
			}
			if matched {
				return true
			}
		}
	}
	return false
}

